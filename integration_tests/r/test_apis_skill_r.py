"""
The mageml-apis skill's R loader, as written, against the test API: httr2 follows the
cursor through every page, with the token from MageML's secrets.
"""
import json
import re
from pathlib import Path

from integration_tests.mage_runner import run_pipeline
from integration_tests.postgres.test_sql_block_matrix import build

REST = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-apis' \
    / 'references' / 'rest.md'

EXPORT_IDS = '''
import json


@data_exporter
def export_ids(orders, **kwargs):
    with open(kwargs['out'], 'w') as file:
        json.dump([int(i) for i in orders['id']], file)
'''


def test_the_r_loader_reads_every_page(mage_project, api_url, tmp_path, monkeypatch):
    from mage_ai.data_preparation.shared.secrets import create_secret

    # The secrets' key goes in the data folder, which is the working folder in tests.
    monkeypatch.setenv('MAGE_DATA_DIR', str(tmp_path / 'data'))
    create_secret('orders_api_token', 'test-token')
    code = re.findall(r'^```r\n(.*?)^```', REST.read_text(), re.S | re.M)[0] \
        .replace('"https://api.example.com/orders"', f'"{api_url}/datasets/orders/pages"') \
        .replace('page_size = 500', 'page_size = 7')
    pipeline = build(mage_project, [
        dict(uuid='load', type='data_loader', language='r', code=code),
        dict(uuid='export', type='data_exporter', code=EXPORT_IDS, upstream=['load']),
    ])
    out = tmp_path / 'ids.json'

    run_pipeline(pipeline, day='2026-01-31', out=str(out))

    assert json.loads(out.read_text()) == list(range(1, 51)), 'every row of the 8 pages'
