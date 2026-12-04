"""
docs/guides/pipelines/model-rollout.mdx as written: the page's registration script, block
and service.yaml (the model's name made unique), the service started the way `mage service
run` starts it, and `mage service call` and `mage service rollout` printing what the page
shows, through the step change and the rollback.
"""
import getpass
import json
import re
import subprocess
import time
import uuid
from pathlib import Path

import pytest
import yaml

from integration_tests.exported_services import (
    RUST_BUILD_TIMEOUT,
    free_port,
    service_binary,
)
from integration_tests.postgres.test_sql_block_matrix import build

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'pipelines' / 'model-rollout.mdx'


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def after(text, marker, kind='text'):
    return re.search(re.escape(marker) + r'.*?```' + kind + r'\n(.*?)\n```', text,
                     re.DOTALL).group(1)


def mage(*args):
    from typer.testing import CliRunner

    from mage_ai.cli.main import app

    result = CliRunner().invoke(app, list(args))
    return result.exit_code, result.output


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_the_tutorial_runs_as_written(mage_project, mlflow_url, monkeypatch):
    pytest.importorskip('sklearn.linear_model')
    import mlflow

    from mage_ai.pipeline_services import local_run

    text = PAGE.read_text()
    code = page_blocks(text)
    assert set(code) == {'register.py', 'score.py', 'service.yaml'}
    registered = f'orders_model_{uuid.uuid4().hex[:8]}'
    monkeypatch.setenv('MLFLOW_TRACKING_URI', mlflow_url)
    mlflow.set_tracking_uri(mlflow_url)
    exec(compile(code['register.py'].replace('orders_model', registered), 'register', 'exec'),
         {})

    pipeline = build(mage_project, [dict(
        uuid='score', type='data_loader',
        code=code['score.py'].replace('orders_model', registered))])
    status, output = mage('service', 'new', 'scoring', '--pipelines', pipeline,
                          '--project', mage_project)
    assert status == 0, output
    definition = yaml.safe_load(code['service.yaml'].replace('orders_model', registered))
    definition['pipelines'] = [pipeline]
    service_yaml = Path(mage_project, 'services', 'scoring', 'service.yaml')
    service_yaml.write_text(yaml.safe_dump(definition, sort_keys=False))

    run = local_run.prepare(mage_project, 'scoring', port=free_port(),
                            engine_binary=service_binary())
    env = dict(run.env, MAGE_SERVICE_ROLLOUT_TICK_SECONDS='2')
    process = subprocess.Popen(run.command, env=env, stdout=subprocess.DEVNULL,
                               stderr=subprocess.STDOUT)
    try:
        deadline = time.time() + 120
        while time.time() < deadline:
            status, output = mage('service', 'rollout', 'scoring', '--project', mage_project)
            if status == 0 and 'canary, 50 %' in output:
                break
            time.sleep(0.5)

        def call():
            status, output = mage('service', 'call', 'scoring', '--var',
                                  'ids=1,2,3,4,5,6,7,8,9,10', '--project', mage_project)
            assert status == 0, output
            return json.loads(output.split('Output of ', 1)[1].split(':\n', 1)[1])

        def rollout_until(expected, timeout=60):
            deadline = time.time() + timeout
            while True:
                status, output = mage('service', 'rollout', 'scoring', '--project',
                                      mage_project)
                if output.strip() == expected or time.time() > deadline:
                    assert output.strip() == expected, output
                    return
                time.sleep(0.5)

        shown = json.loads(after(text, 'mage service call scoring --var ids=1,2,3,4,5,6,7,8,9,10',
                                 'json'))
        assert call() == shown
        rollout_until(after(text, '```bash\nmage service rollout scoring\n```'))

        call()
        moved = after(text, 'Call it once more, wait half a minute')
        rollout_until(moved)
        assert all(r['score'] == 3.0 * r['customer_id'] for r in call())
        assert ('One more call (the step\'s 10 rows) and 20 seconds\nlater the status reads '
                '`promoted, 100 % of keyed rows, step 2 (every step passed)`') in text
        deadline = time.time() + 60
        while True:
            output = mage('service', 'rollout', 'scoring', '--project', mage_project)[1]
            if 'promoted, 100 % of keyed rows, step 2 (every step passed)' in output:
                break
            assert time.time() < deadline, output
            time.sleep(0.5)

        status, output = mage('service', 'rollout', 'scoring', 'rollback', 'orders',
                              '--project', mage_project)
        assert status == 0, output
        assert output.strip() == after(text, 'mage service rollout scoring rollback orders') \
            .replace('by you', f'by {getpass.getuser()}')
        assert all(r['score'] == 2.0 * r['customer_id'] for r in call())
    finally:
        process.terminate()
        process.wait(timeout=30)
