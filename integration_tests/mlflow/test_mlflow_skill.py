"""
The mageml-apis skill's MLflow recipes (references/mlflow.md), as written, against the
test tracking server: a run logged over REST with metrics, params and an artifact, and
the search that picks the best run.
"""
import re
import textwrap
import time
import uuid
from pathlib import Path

import pandas as pd
import pytest
import requests

MLFLOW = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-apis' \
    / 'references' / 'mlflow.md'


def python_blocks():
    return [textwrap.dedent(body) for _, body in
            re.findall(r'^( *)```python\n(.*?)^\1```', MLFLOW.read_text(), re.S | re.M)]


def recipe(mlflow_url, monkeypatch):
    monkeypatch.setenv('MLFLOW_TRACKING_URI', mlflow_url)
    namespace = {'data_exporter': lambda f: f}
    exec(python_blocks()[0], namespace)
    return namespace


def test_a_run_is_logged_over_rest(mlflow_url, monkeypatch):
    skill = recipe(mlflow_url, monkeypatch)
    day = f'2026-01-{uuid.uuid4().hex[:6]}'
    scores = pd.DataFrame({'score': [0.2, 0.4, 0.9]})

    skill['log_scores'](scores, day=day, pipeline_uuid='score_churn')

    api = f'{mlflow_url}/api/2.0/mlflow'
    experiment = skill['experiment_id']('churn-scoring')
    runs = requests.post(f'{api}/runs/search', json={
        'experiment_ids': [experiment], 'filter': f"params.day = '{day}'",
    }, timeout=30).json()['runs']
    assert len(runs) == 1, 'one run per call'
    run = runs[0]
    assert run['info']['status'] == 'FINISHED'
    metrics = {m['key']: m['value'] for m in run['data']['metrics']}
    assert metrics == {'rows': 3.0, 'mean_score': 0.5}
    root = run['info']['artifact_uri'].removeprefix('mlflow-artifacts:/')
    artifact = requests.get(
        f'{mlflow_url}/api/2.0/mlflow-artifacts/artifacts/{root}/summary.json', timeout=30,
    )
    assert artifact.json() == {'rows': 3}, 'the artifact must download as uploaded'


def test_the_search_picks_the_best_finished_run(mlflow_url, monkeypatch):
    skill = recipe(mlflow_url, monkeypatch)
    api = f'{mlflow_url}/api/2.0/mlflow'
    experiment = skill['experiment_id']('churn-training')
    now = int(time.time() * 1000)
    for auc, features in [(0.85, 'v3'), (0.95, 'v3'), (0.99, 'v2')]:
        run = requests.post(f'{api}/runs/create', json={'experiment_id': experiment},
                            timeout=30).json()['run']['info']['run_id']
        requests.post(f'{api}/runs/log-batch', json={
            'run_id': run,
            'params': [{'key': 'features', 'value': features}],
            'metrics': [{'key': 'auc', 'value': auc, 'timestamp': now, 'step': 0}],
        }, timeout=30).raise_for_status()
        requests.post(f'{api}/runs/update', json={'run_id': run, 'status': 'FINISHED'},
                      timeout=30).raise_for_status()

    exec(python_blocks()[1], skill)

    best = skill['best']
    aucs = {m['key']: m['value'] for m in best['data']['metrics']}
    # Earlier runs of this test add runs with the same values; the best v3 AUC is 0.95.
    assert aucs['auc'] == 0.95, 'the best v3 run, not the better v2 one'


def test_the_graphql_recipe_reads_and_checks_errors(mlflow_url):
    path = MLFLOW.parent / 'graphql-grpc-fastapi.md'
    code = re.findall(r'^```python\n(.*?)^```', path.read_text(), re.S | re.M)[0]
    namespace = {'requests': requests, 'ROOT': mlflow_url}

    exec(code, namespace)

    assert namespace['experiment']['name'] == 'Default'
    missing = code.replace("'variables': {'id': '0'}", "'variables': {'id': '424242'}")
    with pytest.raises(ValueError, match='No Experiment with id=424242'):
        exec(missing, dict(namespace))
