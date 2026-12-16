"""
The mageml-apis skill's Python examples, as written, against the test API: the paged
loader reads every page once across a crash, the session retries what can pass later and
nothing else, and a resent batch is applied once.
"""
import json
import re
import textwrap
import uuid
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
import requests

from mage_ai.pipeline_services.runtime.checkpoints import Checkpoint

SKILL = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-apis'


def python_blocks():
    text = (SKILL / 'SKILL.md').read_text()
    return [textwrap.dedent(body) for _, body in
            re.findall(r'^( *)```python\n(.*?)^\1```', text, re.S | re.M)]


@pytest.fixture
def skill(api_url, tmp_path, monkeypatch):
    """The skill's first block with the test API as its server, run in a project folder."""
    monkeypatch.chdir(tmp_path)
    code = python_blocks()[0] \
        .replace("BASE_URL = 'https://api.example.com'", f"BASE_URL = '{api_url}'") \
        .replace("f'{BASE_URL}/orders'", "f'{BASE_URL}/datasets/orders/pages'") \
        .replace("'page_size': 500", "'page_size': 7")
    namespace = {'data_loader': lambda f: f, 'data_exporter': lambda f: f}
    with patch('mage_ai.data_preparation.shared.secrets.get_secret_value',
               return_value='test-token'):
        exec(code, namespace)
    namespace['get_secret_value'] = lambda name: 'test-token'
    return namespace


def test_the_loader_reads_every_page_once_across_a_crash(skill, tmp_path):
    checkpoint = Checkpoint(str(tmp_path / 'checkpoints'), block='load_orders')
    real_get = requests.Session.get
    calls = []

    def get(self, url, **kwargs):
        calls.append(kwargs['params']['cursor'])
        if len(calls) == 3:
            raise requests.ConnectionError('the network dropped')
        return real_get(self, url, **kwargs)

    with patch.object(requests.Session, 'get', get):
        with pytest.raises(requests.ConnectionError):
            skill['load_orders'](day='2026-01-31', checkpoint=checkpoint)
        orders = skill['load_orders'](day='2026-01-31', checkpoint=checkpoint)

    assert orders['id'].tolist() == list(range(1, 51)), 'every row once, in order'
    # 50 rows in pages of 7 are 8 pages; the failed call is the only extra one.
    assert len(calls) == 9, f'a page was read twice: {calls}'
    assert calls[2] == calls[3], 'the retried attempt must resume at the failed page'


def test_the_session_retries_429_and_honors_retry_after(skill, api_url):
    key = uuid.uuid4().hex
    response = skill['session']('test-token').get(
        f'{api_url}/flaky/{key}', params={'failures': 2, 'code': 429}, timeout=(5, 60),
    )

    assert response.json()['calls'] == 3, 'two 429s, then the answer'


def test_the_session_does_not_retry_a_404(skill, api_url):
    key = uuid.uuid4().hex
    response = skill['session']('test-token').get(
        f'{api_url}/flaky/{key}', params={'failures': 2, 'code': 404}, timeout=(5, 60),
    )

    assert response.status_code == 404
    calls = requests.get(f'{api_url}/flaky/{key}/calls', timeout=5).json()['calls']
    assert calls == 1, 'a 404 fails the same way again; it must not be retried'


def test_a_resent_batch_is_applied_once(skill, api_url):
    collection = f'skill_{uuid.uuid4().hex[:8]}'
    code = python_blocks()[1].replace(
        "url = f'{BASE_URL}/orders'",
        f"url = f'{{BASE_URL}}/collections/{collection}?mode=append'",
    )
    exec(code, skill)
    orders = pd.DataFrame({'id': range(2500), 'amount': [1.5] * 2500})

    skill['send_orders'](orders)
    skill['send_orders'](orders)

    stored = requests.get(f'{api_url}/collections/{collection}', params={'format': 'json'},
                          timeout=30).json()
    assert len(stored) == 2500, 'the second run must not add the batches again'


def reference_blocks(language):
    text = (SKILL / 'references' / 'rest.md').read_text()
    return re.findall(rf'^```{language}\n(.*?)^```', text, re.S | re.M)


EXPORT_IDS = '''
import json


@data_exporter
def export_ids(orders, **kwargs):
    with open(kwargs['out'], 'w') as file:
        json.dump([int(i) for i in orders['id']], file)
'''


def run_loader(project, language, code, out, config=None):
    from integration_tests.mage_runner import run_pipeline
    from integration_tests.postgres.test_sql_block_matrix import build

    pipeline = build(project, [
        dict(uuid='load', type='data_loader', language=language, code=code, config=config),
        dict(uuid='export', type='data_exporter', code=EXPORT_IDS, upstream=['load']),
    ])
    run_pipeline(pipeline, day='2026-01-31', out=str(out))
    return json.loads(out.read_text())


def test_the_rust_loader_reads_every_page(mage_project, api_url, tmp_path):
    import shutil

    if shutil.which('cargo') is None:
        pytest.skip('Rust is not installed')
    # Appended as text: the file holds Jinja, which a YAML dump would requote.
    io_config = Path(mage_project) / 'io_config.yaml'
    if 'skill_api:' not in io_config.read_text():
        with open(io_config, 'a') as file:
            file.write('\nskill_api:\n  ORDERS_API_TOKEN: test-token\n')
    code = reference_blocks('rust')[0] \
        .replace('"https://api.example.com"', f'"{api_url}"') \
        .replace('"{BASE_URL}/orders"', '"{BASE_URL}/datasets/orders/pages"') \
        .replace('("page_size", "500")', '("page_size", "7")')

    ids = run_loader(mage_project, 'rust', code, tmp_path / 'ids.json',
                     config=dict(data_provider_profile='skill_api'))

    assert ids == list(range(1, 51)), 'every row of the 8 pages, once'
