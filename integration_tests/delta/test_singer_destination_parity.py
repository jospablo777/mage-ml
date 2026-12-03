"""
The Delta Lake S3 Singer destination (`mage-service singer destination delta_lake_s3`,
ADR-0050) against what MageML's Python program wrote for the same lines, in MinIO
(recorded in singer_expected/delta_lake_s3.json while it existed): the table's columns
(names and types, in order), rows and partition columns, and the state
(`_mage_created_at` and `_mage_updated_at` aside, which hold the run's time). Types and odd
values, columns added by later syncs, overwrite mode, partitions, a failing batch, and
objects left in a table's place without a Delta log.
"""
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from integration_tests.exported_services import stream_service_binary
from integration_tests.singer_expected import compact, expected

DESTINATION = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
               / 'destinations' / 'delta_lake_s3' / '__init__.py')
INTERNAL = ('_mage_created_at', '_mage_updated_at')


@pytest.fixture
def place(bucket, s3_settings):
    return dict(
        bucket=bucket,
        object_key_path=f'lake/{uuid.uuid4().hex[:8]}',
        aws_access_key_id=s3_settings['aws_access_key_id'],
        aws_secret_access_key=s3_settings['aws_secret_access_key'],
        aws_endpoint=s3_settings['endpoint_url'],
        aws_region='us-east-1',
    )


def storage_options(place):
    return {
        'AWS_ENDPOINT_URL': place['aws_endpoint'],
        'AWS_ACCESS_KEY_ID': place['aws_access_key_id'],
        'AWS_SECRET_ACCESS_KEY': place['aws_secret_access_key'],
        'AWS_REGION': 'us-east-1',
        'AWS_ALLOW_HTTP': 'true',
    }


def command(program, config, input_path, state_path):
    arguments = ['--config_json', json.dumps(config), '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        return [sys.executable, str(DESTINATION), *arguments]
    return [str(stream_service_binary()), 'singer', 'destination', 'delta_lake_s3',
            '--log_to_stdout', '1', *arguments]


def write(program, place, table, lines, tmp_path, **extra):
    folder = tmp_path / f'{program}_{table}_{uuid.uuid4().hex[:6]}'
    folder.mkdir(parents=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    config = dict(place, table=table, **extra)
    started = time.monotonic()
    result = subprocess.run(command(program, config, input_path, state_path),
                            capture_output=True, text=True, timeout=900)
    seconds = time.monotonic() - started
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr, seconds


def table_uri(place, table):
    return f's3://{place["bucket"]}/{place["object_key_path"]}/{table}'


def read(place, table):
    """The table's columns (name: type) and its rows, sorted, without the run's times."""
    import pyarrow as pa
    from deltalake import DeltaTable

    delta = DeltaTable(table_uri(place, table), storage_options=storage_options(place))
    data = pa.table(delta.to_pyarrow_dataset().to_table())
    columns = [f'{f.name}: {f.type}' for f in data.schema if f.name not in INTERNAL]
    rows = sorted(json.dumps({k: v for k, v in row.items() if k not in INTERNAL},
                             sort_keys=True, default=str) for row in data.to_pylist())
    return columns, rows, delta.metadata().partition_columns


def python_outcome(place, lines, tmp_path, **extra):
    """What the Python program wrote: its state and its table."""
    code, state, output, _ = write('python', place, 'python', lines, tmp_path, **extra)
    assert code == 0, output[-3000:]
    return outcome(state, read(place, 'python'))


def outcome(state, table):
    columns, rows, partitions = table
    return json.loads(json.dumps(dict(
        state=json.loads(state) if state else None,
        table=dict(columns=columns, rows=compact(rows), count=len(rows),
                   partitions=partitions),
    ), default=str))


def check(key, place, lines, tmp_path, rows=None, **extra):
    """The engine's table and state, as the Python program wrote them for these lines."""
    want = expected('delta_lake_s3', key,
                    lambda: python_outcome(place, lines, tmp_path, **extra))
    code, state, output, _ = write('rust', place, 'rust', lines, tmp_path, **extra)
    assert code == 0, output[-3000:]
    got = outcome(state, read(place, 'rust'))
    assert got == want
    if rows is not None:
        assert got['table']['count'] == rows


def schema_line(properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream='s', schema=dict(properties=properties),
                           **extra))


def record(**values):
    return json.dumps(dict(type='RECORD', stream='s', record=values))


def state(**bookmark):
    return json.dumps(dict(type='STATE', value=dict(bookmarks=dict(s=bookmark))))


ODD = {
    'id': {'type': ['integer']},
    'n': {'type': ['null', 'number']},
    'b': {'type': ['null', 'boolean']},
    'text': {'type': ['null', 'string']},
    'obj': {'type': ['null', 'object']},
    'list': {'type': ['null', 'array']},
    'mixed': {'type': ['null', 'string', 'number', 'object', 'boolean']},
    'when': {'type': ['null', 'string'], 'format': 'date-time'},
    'any': {'anyOf': [{'type': 'null'}, {'type': 'integer'}]},
}


def test_types_and_odd_values(place, tmp_path):
    lines = [schema_line(ODD, key_properties=['id'])] + [
        record(id=1, n=1e16, b=True, text='it\'s "q" \\ \t\n 🚀 Zürich',
               obj={'z': 1, 'a': [1.5, None]}, list=[1, 'x', None], mixed='a',
               when='2026-12-03T01:02:03.456789+00:00', any=-2**63),
        record(id=2, n=-0.0, b=False, text='', obj={}, list=[], mixed=1.5, any=2**63 - 1),
        record(id=3, n=0.1, mixed={'nested': True}, when='2026-12-03'),
        record(id=4, n=5e-324, mixed=True, text=None),
        record(id=5, n=123, mixed=7),
    ] + [state(id=5)]
    check('types_and_odd_values', place, lines, tmp_path, rows=5)


def test_many_records_in_several_batches(place, tmp_path):
    lines = [schema_line({'id': {'type': ['integer']}, 'v': {'type': ['string']},
                          'x': {'type': ['null', 'number']}})]
    lines += [record(id=i, v=f'value {i}', x=i / 7 if i % 3 else None) for i in range(20000)]
    check('many_records', place, lines, tmp_path, rows=20000, maximum_batch_size_mb=0.5)


def test_later_syncs_add_columns_and_cast_to_the_tables_types(place, tmp_path):
    first = [schema_line({'id': {'type': ['integer']}, 'k': {'type': ['string']}}),
             record(id=1, k='a')]
    check('later_syncs_first', place, first, tmp_path)
    second = [schema_line({'n': {'type': ['number']}, 'id': {'type': ['string']}}),
              record(id='2', n=1.5)]
    check('later_syncs_second', place, second, tmp_path, rows=2)


def test_partitioned_tables_and_new_columns(place, tmp_path):
    properties = {'a': {'type': ['integer']}, 'k': {'type': ['string']},
                  'b': {'type': ['integer']}}
    first = [schema_line(properties, partition_keys=['k']),
             record(a=1, k='x', b=2), record(a=3, k='y', b=4), record(a=5, k=None, b=6)]
    check('partitioned_first', place, first, tmp_path)
    second = [schema_line({'x': {'type': ['boolean']}, **properties}, partition_keys=['k']),
              record(x=True, a=7, k='z', b=8)]
    check('partitioned_second', place, second, tmp_path, rows=4)


@pytest.mark.parametrize('partitioned', [False, True])
def test_overwrite_replaces_once_per_sync(place, tmp_path, partitioned):
    extra = dict(partition_keys=['k']) if partitioned else {}
    schema = schema_line({'id': {'type': ['integer']}, 'k': {'type': ['string']}}, **extra)
    first = [schema] + [record(id=i, k='abc'[i % 3]) for i in range(30)]
    key = 'overwrite_partitioned' if partitioned else 'overwrite'
    check(f'{key}_first', place, first, tmp_path)
    second = [schema] + [record(id=100 + i, k='ad'[i % 2]) for i in range(40)]
    check(f'{key}_second', place, second, tmp_path, mode='overwrite',
          maximum_batch_size_mb=0.0005)


def test_a_float_with_a_fraction_fails_the_batch(place, tmp_path):
    """I-683: Python wrote 2.5 as 2 into an integer column when type checks were off."""
    lines = [schema_line({'id': {'type': ['integer']}}, disable_column_type_check=True),
             record(id=1), record(id=2.5)]
    rust = write('rust', place, 'rust', lines, tmp_path)
    assert rust[0] != 0 and 'is not an integer' in rust[2], rust[2][-2000:]


def test_objects_left_without_a_delta_log_are_removed(place, s3, tmp_path):
    for table in ('python', 'rust'):
        s3.put_object(Bucket=place['bucket'],
                      Key=f'{place["object_key_path"]}/{table}/part-old.parquet', Body=b'old')
    lines = [schema_line({'id': {'type': ['integer']}}), record(id=1)]
    check('objects_left', place, lines, tmp_path, rows=1)
    keys = [o['Key'] for o in s3.list_objects_v2(
        Bucket=place['bucket'], Prefix=f'{place["object_key_path"]}/rust/')['Contents']]
    assert not any(k.endswith('part-old.parquet') for k in keys)


def test_test_connection_and_truncate_table(place, tmp_path):
    config = json.dumps(dict(place, table='t'))
    binary = str(stream_service_binary())
    ok = subprocess.run([binary, 'singer', 'destination', 'delta_lake_s3', '--config_json',
                         config, '--test_connection'], capture_output=True, text=True)
    assert ok.returncode == 0, ok.stderr
    wrong = subprocess.run([binary, 'singer', 'destination', 'delta_lake_s3', '--config_json',
                            json.dumps(dict(place, table='t', bucket='missing-bucket')),
                            '--test_connection'], capture_output=True, text=True)
    assert wrong.returncode != 0
    truncate = subprocess.run([binary, 'singer', 'destination', 'delta_lake_s3', '--config_json',
                               config, '--truncate_table'], capture_output=True, text=True)
    assert truncate.returncode != 0
    assert 'DeltaLakeS3 cannot truncate its table before a FULL_TABLE sync.' in truncate.stderr


def test_cleanup_without_a_log_leaves_other_tables(place, s3, tmp_path):
    """Objects in a table's place without a Delta log are removed before the first write,
    and only those: a table named orders kept orders_archive's objects."""
    prefix = place['object_key_path']
    s3.put_object(Bucket=place['bucket'], Key=f'{prefix}/orders/stale.parquet', Body=b'x')
    s3.put_object(Bucket=place['bucket'], Key=f'{prefix}/orders_archive/keep.parquet',
                  Body=b'x')
    lines = [schema_line({'id': {'type': ['integer']}}), record(id=1)]
    code, _, output, _ = write('rust', place, 'orders', lines, tmp_path)
    assert code == 0, output[-3000:]
    keys = {o['Key'] for o in s3.list_objects_v2(Bucket=place['bucket'],
                                                 Prefix=f'{prefix}/')['Contents']}
    assert f'{prefix}/orders_archive/keep.parquet' in keys
    assert f'{prefix}/orders/stale.parquet' not in keys
