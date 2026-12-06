"""
The S3 destination through a network cut (integration_tests/network_cut.py), against MinIO:
connections reset, or answers lost after MinIO stored an object. Either way the bucket
holds every record once: an object written again after a lost answer must replace the
first, not sit beside it.
"""
import io
import json

import pytest

from integration_tests.exported_services import stream_service_binary
from integration_tests.network_cut import proxied, run_through_cut

ROWS = 200_000


def lines(path):
    out = [dict(type='SCHEMA', stream='orders', key_properties=['id'],
                schema=dict(properties=dict(id=dict(type=['integer']),
                                            v=dict(type=['null', 'string']))))]
    out += [dict(type='RECORD', stream='orders', record=dict(id=i, v='x' * 100))
            for i in range(ROWS)]
    out.append(dict(type='STATE', value=dict(bookmarks=dict(orders=dict(id=ROWS - 1)))))
    path.write_text('\n'.join(json.dumps(line) for line in out) + '\n')
    return path


def ids_in(s3, bucket):
    import pandas as pd

    ids = []
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix='lake/'):
        for item in page.get('Contents', []):
            body = s3.get_object(Bucket=bucket, Key=item['Key'])['Body'].read()
            ids += list(pd.read_parquet(io.BytesIO(body))['id'])
    return ids


@pytest.mark.parametrize('kind', ['reset', 'lost_answers'])
def test_every_record_is_in_the_bucket_once_through_a_cut(
        kind, toxiproxy_url, s3_settings, s3, bucket, tmp_path):
    with proxied(toxiproxy_url, 'minio:9000') as (proxy, host, port):
        config = dict(bucket=bucket, table='orders',
                      aws_access_key_id=s3_settings['aws_access_key_id'],
                      aws_secret_access_key=s3_settings['aws_secret_access_key'],
                      aws_endpoint=f'http://{host}:{port}', aws_region='us-east-1',
                      object_key_path='lake', file_type='parquet')
        command = [stream_service_binary(), 'singer', 'destination', 'amazon_s3',
                   '--log_to_stdout', '1', '--config_json', json.dumps(config),
                   '--input_file_path', lines(tmp_path / 'in.jsonl'),
                   '--state', tmp_path / 'state.json']
        # The upload follows the records' processing, in about a second.
        result, during = run_through_cut(command, toxiproxy_url, proxy, after=0.2,
                                         lasting=3.0, kind=kind,
                                         when='Process record data for stream')
    assert during
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    ids = ids_in(s3, bucket)
    assert (len(ids), len(set(ids))) == (ROWS, ROWS)
