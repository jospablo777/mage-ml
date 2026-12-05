"""
Rollouts in an exported service (ROLLOUTS.md), end to end: versions of a model registered in
MLflow, a service whose definition rolls a challenger out, requests over HTTP that get the
challenger's scores for the keys its share covers, the engine moving the share on and
promoting it, a broken challenger rolled back while callers keep the champion's scores,
and `mage-service rollout` on the running service.
"""
import json
import subprocess
import time

import pytest

from integration_tests.exported_services import (
    RUST_BUILD_TIMEOUT,
    TOKEN,
    RunningService,
    service_binary,
)
from integration_tests.models.test_challengers import SCORE, request
from integration_tests.postgres.test_sql_block_matrix import block_uuid, build


def register(mlflow_url, monkeypatch, broken=False) -> str:
    """A model's versions: 2x, 3x, and (broken) one fitted on two columns."""
    mlflow = pytest.importorskip('mlflow')
    linear = pytest.importorskip('sklearn.linear_model')
    import uuid

    import numpy as np

    name = f'churn_{uuid.uuid4().hex[:8]}'
    monkeypatch.setenv('MLFLOW_TRACKING_URI', mlflow_url)
    mlflow.set_tracking_uri(mlflow_url)
    x = np.arange(10, dtype=float).reshape(-1, 1)
    fits = [(x, 2.0), (np.hstack([x, x]) if broken else x, 3.0)]
    for features, slope in fits:
        model = linear.LinearRegression().fit(features, x[:, 0] * slope)
        with mlflow.start_run():
            mlflow.sklearn.log_model(model, name='model', registered_model_name=name)
    return name


def start(mage_project, tmp_path, registered, rollout):
    from mage_ai.pipeline_services import export

    pipeline = build(mage_project, [dict(uuid='score', type='data_loader', code=SCORE)])
    captured = export.capture(
        mage_project, [pipeline], name='scoring', models=[f'churn=models:/{registered}/1'],
        challengers=dict(churn=dict(sample=1.0, rollout=rollout, challengers=[
            dict(name='v2', uri=f'models:/{registered}/2'),
        ])),
    )
    directory = export.write(captured, str(tmp_path / 'service'), force=True)
    [model] = json.loads((directory / 'service.json').read_text())['models']
    assert model['rollout'] == rollout
    service = RunningService(service_binary(), directory, tmp_path / 'data',
                             MAGE_SERVICE_ROLLOUT_TICK_SECONDS='0.3')
    service.start()
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            service.get('/healthz')
            break
        except OSError:
            time.sleep(0.25)
    return service, pipeline, block_uuid(pipeline, 'score')


def rollout_state(service, until, timeout=30):
    deadline = time.time() + timeout
    while True:
        [rollout] = service.get('/v1/rollouts')['rollouts']
        if rollout['state'] and until(rollout['state']):
            return rollout
        if time.time() > deadline:
            raise AssertionError(rollout)
        time.sleep(0.2)


def rollout_action(service, action):
    done = subprocess.run(
        [str(service.binary), 'rollout', action, 'churn', '--port', str(service.port),
         '--token', TOKEN], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_a_challenger_takes_its_share_by_key_moves_on_and_is_promoted(
        mage_project, mlflow_url, tmp_path, monkeypatch):
    from mage_ai.pipeline_services.models import served_by_challenger

    registered = register(mlflow_url, monkeypatch)
    rollout = dict(challenger='v2', steps=[0.5, 1.0], hold_seconds=8.0, min_rows=5,
                   gates=dict(max_error_rate=0.01, max_latency_ratio=50.0), promote='auto')
    service, pipeline, block = start(mage_project, tmp_path, registered, rollout)
    try:
        rollout_state(service, lambda s: s['share'] == 0.5)
        # Paused at 50 % for the two requests: a hold of any length ran out between them on
        # a slow runner (I-812). The step needs min_rows before it moves, so nothing moves
        # before the pause.
        rollout_action(service, 'pause')
        rollout_state(service, lambda s: s['status'] == 'paused')
        ids = list(range(1, 41))
        run = request(service.port, pipeline, block, ids)
        assert run['status'] == 'completed', run
        served = {i for i in ids if served_by_challenger('churn', 'v2', i, 0.5)}
        assert 5 < len(served) < 35
        assert [r['score'] for r in run['output']] == pytest.approx(
            [(3.0 if i in served else 2.0) * i for i in ids])
        # The same keys again: the same split.
        again = request(service.port, pipeline, block, ids)
        assert again['output'] == run['output']
        # A resumed step counts its rows from then: these let it move on.
        rollout_action(service, 'resume')
        assert request(service.port, pipeline, block, ids)['status'] == 'completed'

        state = rollout_state(service, lambda s: s['share'] == 1.0, timeout=60)['state']
        assert (state['status'], state['step']) == ('canary', 1)
        run = request(service.port, pipeline, block, ids)
        assert [r['score'] for r in run['output']] == pytest.approx([3.0 * i for i in ids])

        promoted = rollout_state(service, lambda s: s['status'] == 'promoted', timeout=60)
        assert [c['status'] for c in promoted['state']['history']] == [
            'canary', 'paused', 'canary', 'canary', 'promoted']

        import urllib.request

        with urllib.request.urlopen(f'http://127.0.0.1:{service.port}/metrics',
                                    timeout=30) as response:
            metrics = response.read().decode()
        assert ('mage_service_rollout_share{model="churn",challenger="v2",status="promoted"} 1'
                in metrics), metrics

        printed = subprocess.run(
            [str(service.binary), 'rollout', 'status', '--port', str(service.port),
             '--token', TOKEN], capture_output=True, text=True, timeout=30)
        assert printed.returncode == 0, printed.stderr
        assert printed.stdout.splitlines()[0].startswith(
            'churn -> v2: promoted, 100 % of keyed rows, step 2 (every step passed)')
    finally:
        service.stop()


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_a_failing_challenger_is_rolled_back_and_callers_keep_the_champion(
        mage_project, mlflow_url, tmp_path, monkeypatch):
    registered = register(mlflow_url, monkeypatch, broken=True)
    rollout = dict(challenger='v2', steps=[0.5, 1.0], hold_seconds=60.0, min_rows=5,
                   gates=dict(max_error_rate=0.01), promote='auto')
    service, pipeline, block = start(mage_project, tmp_path, registered, rollout)
    try:
        rollout_state(service, lambda s: s['share'] == 0.5)
        ids = list(range(1, 41))
        run = request(service.port, pipeline, block, ids)
        # The challenger fails on its rows; the champion answers them.
        assert [r['score'] for r in run['output']] == pytest.approx([2.0 * i for i in ids])

        rolled = rollout_state(service, lambda s: s['status'] == 'rolled_back')
        assert rolled['state']['share'] == 0
        assert rolled['state']['reason'].startswith('the challenger failed on 100 % of rows')
        assert rolled['step']['fallback_rows'] > 5

        printed = subprocess.run(
            [str(service.binary), 'rollout', 'promote', 'churn', '--port', str(service.port),
             '--token', TOKEN], capture_output=True, text=True, timeout=30)
        assert printed.returncode == 1
        assert "a rolled_back rollout can't promote" in printed.stderr
    finally:
        service.stop()
