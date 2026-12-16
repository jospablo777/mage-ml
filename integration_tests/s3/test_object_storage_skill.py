"""
The mageml-object-storage skill's Python examples, as written, against MinIO: a day lands
in its own folder, a lazy scan reads only that day, and listing pages through the keys.
"""
import re
import textwrap
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import yaml

SKILL = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-object-storage'


def python_blocks():
    return [textwrap.dedent(body) for _, body in re.findall(
        r'^( *)```python\n(.*?)^\1```', (SKILL / 'SKILL.md').read_text(), re.S | re.M,
    )]


def test_days_land_in_their_folders_and_scan_one_day(s3_settings, bucket, tmp_path):
    profile = dict(
        AWS_ACCESS_KEY_ID=s3_settings['aws_access_key_id'],
        AWS_SECRET_ACCESS_KEY=s3_settings['aws_secret_access_key'],
        AWS_ENDPOINT=s3_settings['endpoint_url'],
        AWS_REGION='us-east-1',
    )
    (tmp_path / 'io_config.yaml').write_text(yaml.safe_dump({'default': profile}))
    land, scan, listing = [code.replace('shop-lake', bucket) for code in python_blocks()]
    scan = scan.replace(
        "# 'aws_endpoint_url': 'http://minio:9000', 'aws_allow_http': 'true',",
        f"'aws_endpoint_url': '{s3_settings['endpoint_url']}', 'aws_allow_http': 'true',",
    )
    secrets = {'lake_access_key': s3_settings['aws_access_key_id'],
               'lake_secret_key': s3_settings['aws_secret_access_key']}
    namespace = {'data_exporter': lambda f: f, 'data_loader': lambda f: f}

    with patch('mage_ai.settings.repo.get_repo_path', return_value=str(tmp_path)), \
            patch('mage_ai.data_preparation.shared.secrets.get_secret_value', secrets.get):
        exec(land, namespace)
        for day, ids in [('2026-01-30', [1, 2]), ('2026-01-31', [3, 4, 5])]:
            namespace['land_orders'](pd.DataFrame({'id': ids, 'amount': [1.5] * len(ids)}),
                                     day=day)
        namespace['land_orders'](pd.DataFrame({'id': [3, 4], 'amount': [2.0, 2.0]}),
                                 day='2026-01-31')
        exec(scan, namespace)
        orders = namespace['load_orders'](day='2026-01-31')

    assert orders['id'].to_list() == [3, 4], 'the rerun replaced the day; one day is read'
    assert str(orders.schema['day']) == 'Date'

    from mage_ai.io.config import ConfigFileLoader
    from mage_ai.io.s3 import S3

    namespace.update(S3=S3, config=ConfigFileLoader(str(tmp_path / 'io_config.yaml'),
                                                    'default'))
    S3.with_config(namespace['config']).client.put_object(
        Bucket=bucket, Key='inbox/a.json', Body=b'[]',
    )
    exec(listing, namespace)
    assert namespace['keys'] == ['inbox/a.json']
