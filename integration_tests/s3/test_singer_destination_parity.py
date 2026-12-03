"""
The Rust Amazon S3 Singer destination (`mage-service singer destination amazon_s3`,
ADR-0050) against the Python one it replaces, in MinIO: the same lines under two prefixes,
then every object compared. Parquet: the same columns, types, rows and pandas metadata;
CSV: the same text. `_mage_created_at` and `_mage_updated_at` hold each run's time and are
left out. Odd values, date-time columns, header case, date partitions, many batches, and a
batch both programs refuse.
"""
import csv
import io
import json
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from integration_tests.exported_services import stream_service_binary

DESTINATION = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
               / 'destinations' / 'amazon_s3' / '__init__.py')
INTERNAL = ('_mage_created_at', '_mage_updated_at')


@pytest.fixture
def place(bucket, s3_settings):
    return dict(
        bucket=bucket,
        aws_access_key_id=s3_settings['aws_access_key_id'],
        aws_secret_access_key=s3_settings['aws_secret_access_key'],
        aws_endpoint=s3_settings['endpoint_url'],
        aws_region='us-east-1',
    )


def command(program, config, input_path, state_path):
    arguments = ['--config_json', json.dumps(config), '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        return [sys.executable, str(DESTINATION), *arguments]
    return [str(stream_service_binary()), 'singer', 'destination', 'amazon_s3',
            '--log_to_stdout', '1', *arguments]


def write(program, place, lines, tmp_path, **extra):
    folder = tmp_path / f'{program}_{uuid.uuid4().hex[:6]}'
    folder.mkdir(parents=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    config = dict(place, object_key_path=f'lake/{program}', **extra)
    result = subprocess.run(command(program, config, input_path, state_path),
                            capture_output=True, text=True, timeout=900)
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def objects(s3, bucket, prefix):
    """The objects under prefix: (key without the file name, bytes), in name order."""
    keys = sorted(o['Key'] for page in s3.get_paginator('list_objects_v2').paginate(
        Bucket=bucket, Prefix=prefix) for o in page.get('Contents', []))
    return [(key.rsplit('/', 1)[0][len(prefix):],
             s3.get_object(Bucket=bucket, Key=key)['Body'].read()) for key in keys]


def parquet_contents(data):
    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(data))
    pandas = json.loads(table.schema.metadata[b'pandas'])
    pandas.pop('creator')
    pandas.pop('pandas_version')
    pandas['columns'] = [c for c in pandas['columns'] if c['name'] not in INTERNAL]
    table = table.drop_columns([n for n in INTERNAL if n in table.column_names])
    return [str(f) for f in table.schema], table.to_pylist(), pandas


def csv_contents(data):
    rows = list(csv.reader(io.StringIO(data.decode())))
    keep = [i for i, name in enumerate(rows[0]) if name.lower() not in INTERNAL]
    return [[row[i] for i in keep] for row in rows]


def both(place, lines, tmp_path, s3, **extra):
    python = write('python', place, lines, tmp_path, **extra)
    rust = write('rust', place, lines, tmp_path, **extra)
    return (python, objects(s3, place['bucket'], 'lake/python/')), \
        (rust, objects(s3, place['bucket'], 'lake/rust/'))


def assert_same(python, rust, file_type='parquet', files=None):
    ((py_code, py_state, py_out), py_objects), ((rs_code, rs_state, rs_out), rs_objects) = \
        python, rust
    assert py_code == 0, py_out[-3000:]
    assert rs_code == 0, rs_out[-3000:]
    assert (json.loads(rs_state) if rs_state else None) == \
        (json.loads(py_state) if py_state else None)
    assert [k for k, _ in rs_objects] == [k for k, _ in py_objects]
    if files is not None:
        assert len(py_objects) == files
    read = parquet_contents if file_type == 'parquet' else csv_contents
    for (_, py_data), (_, rs_data) in zip(py_objects, rs_objects):
        assert read(rs_data) == read(py_data)


def schema_line(properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream='s', schema=dict(properties=properties),
                           **extra))


def record(**values):
    return json.dumps(dict(type='RECORD', stream='s', record=values))


ODD = {
    'id': {'type': ['integer']},
    'n': {'type': ['null', 'number']},
    'b': {'type': ['null', 'boolean']},
    'text': {'type': ['null', 'string']},
    'obj': {'type': ['null', 'object']},
    'list': {'type': ['null', 'array']},
    'mixed': {'type': ['null', 'string', 'number', 'object', 'boolean']},
    'when': {'type': ['null', 'string'], 'format': 'date-time'},
    'big': {'type': ['null', 'integer']},
}


def odd_lines():
    return [schema_line(ODD, key_properties=['id'], disable_column_type_check=True)] + [
        record(id=1, n=1e16, b=True, text='it\'s "q", \\ \t\n 🚀 Zürich',
               obj={'z': 1, 'a': [1.5, None]}, list=[1, None], mixed='a',
               when='2026-03-08T01:00:00-05:00', big=2**63),
        record(id=2, n=-0.0, b=False, text='', obj={}, list=[], mixed=1.5,
               when='2026-03-08T03:00:00.123456789-04:00', big=None),
        record(id=3, n=0.1, mixed={'nested': True}, when=None, big=2**64),
        record(id=4, n=5e-324, mixed=True, text=None, obj={'b': 'y'}, list=[2]),
        record(id=5, n=None, mixed=7, when='2026-01-01'),
    ]


@pytest.mark.parametrize('file_type', ['parquet', 'csv'])
def test_odd_values(place, tmp_path, s3, file_type):
    assert_same(*both(place, odd_lines(), tmp_path, s3, table='odd', file_type=file_type),
                file_type=file_type, files=1)


@pytest.mark.parametrize('file_type', ['parquet', 'csv'])
def test_many_batches_header_case_and_date_partitions(place, tmp_path, s3, file_type):
    lines = [schema_line({'Id': {'type': ['integer']}, 'Value': {'type': ['string']},
                          'X': {'type': ['null', 'number']}})]
    lines += [record(Id=i, Value=f'v {i}', X=i / 7 if i % 3 else None) for i in range(6000)]
    assert_same(*both(place, lines, tmp_path, s3, table='many', file_type=file_type,
                      maximum_batch_size_mb=0.1, column_header_format='lower',
                      date_partition_format='%Y'), file_type=file_type)


def test_a_date_that_is_not_iso_8601_fails_in_both(place, tmp_path, s3):
    lines = [schema_line({'at': {'type': ['string'], 'format': 'date-time'}}),
             record(at='01/02/2026')]
    (python, _), (rust, _) = both(place, lines, tmp_path, s3, table='bad', file_type='parquet')
    assert python[0] != 0 and 'Column at' in python[2], python[2][-2000:]
    assert rust[0] != 0 and 'Column at' in rust[2], rust[2][-2000:]


def test_test_connection_and_truncate_table(place):
    binary = str(stream_service_binary())
    config = json.dumps(dict(place, object_key_path='lake', table='t', file_type='csv'))
    ok = subprocess.run([binary, 'singer', 'destination', 'amazon_s3', '--config_json', config,
                         '--test_connection'], capture_output=True, text=True)
    assert ok.returncode == 0, ok.stderr
    missing = json.dumps(dict(place, bucket='missing-bucket', object_key_path='lake',
                              table='t', file_type='csv'))
    wrong = subprocess.run([binary, 'singer', 'destination', 'amazon_s3', '--config_json',
                            missing, '--test_connection'], capture_output=True, text=True)
    assert wrong.returncode != 0
    truncate = subprocess.run([binary, 'singer', 'destination', 'amazon_s3', '--config_json',
                               config, '--truncate_table'], capture_output=True, text=True)
    assert 'AmazonS3 cannot truncate its table before a FULL_TABLE sync.' in truncate.stderr
