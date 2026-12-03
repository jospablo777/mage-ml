"""
The Amazon S3 source and destination of Mage's data integration pipelines (the engine's
Singer connectors), against MinIO. The source's values: test_singer_source_parity.py.
"""
import datetime as dt
import decimal
import io
import json
import subprocess

import polars as pl
import pytest

FRAME = pl.DataFrame({
    'n': [2**53 + 1, None, -(2**63)],
    'text': ['ñ "q"\n', '', None],
    'flag': [True, None, False],
    'day': [dt.date(2024, 2, 29), None, dt.date(1, 1, 1)],
    'at': pl.Series([dt.datetime(2024, 1, 1, 12, 0, 0, 123456, tzinfo=dt.timezone.utc), None,
                     dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)]),
    'dec': pl.Series([decimal.Decimal('1.10'), None, decimal.Decimal('-9.99')],
                     dtype=pl.Decimal(10, 2)),
    'ints': [[1, None], None, []],
    'record': [{'a': 1, 'b': 'x'}, None, {'a': None, 'b': None}],
    'vector': pl.Series([[0.5, 1.5], None, [2.5, None]], dtype=pl.Array(pl.Float64, 2)),
})
FLAT = ['n', 'text', 'flag']


def read_source(config, tmp_path):
    """The engine's S3 source: the stream's types and records, every column selected."""
    from integration_tests.postgres.test_integrations import singer_binary

    command = [str(singer_binary()), 'singer', 'source', 'amazon_s3', '--config_json',
               json.dumps(config)]
    found = subprocess.run([*command, '--discover'], capture_output=True, text=True,
                           timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    stream = catalog['streams'][0]
    for item in stream['metadata']:
        item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    result = subprocess.run([*command, '--catalog', str(path)], capture_output=True,
                            text=True, timeout=300, check=True)
    types = {
        name: [t for t in prop['type'] if t != 'null'][0]
        for name, prop in stream['schema']['properties'].items()
    }
    records = [json.loads(line)['record'] for line in result.stdout.splitlines()
               if line.startswith('{"type": "RECORD"')]
    for record in records:
        record.pop('_s3_last_modified')
    return types, records


def write_with_engine(connector_config, file_type, schema, records, tmp_path):
    """One sync of the S3 Singer destination (the engine's): the records, as Mage hands
    them over (JSON lines), in one file."""
    import simplejson

    from integration_tests.exported_services import stream_service_binary

    folder = tmp_path / f'sync_{len(list(tmp_path.glob("sync_*")))}'
    folder.mkdir()
    lines = [json.dumps(dict(type='SCHEMA', stream='orders', schema=schema,
                             key_properties=[]))]
    lines += [simplejson.dumps(dict(type='RECORD', stream='orders', record=r),
                               use_decimal=True, default=str) for r in records]
    (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
    config = dict(connector_config, object_key_path='out', table='orders', file_type=file_type)
    result = subprocess.run(
        [str(stream_service_binary()), 'singer', 'destination', 'amazon_s3', '--config_json',
         json.dumps(config), '--input_file_path', str(folder / 'input.jsonl')],
        capture_output=True, text=True, timeout=300,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]


def written(s3, bucket, file_type):
    frames = []
    for item in s3.list_objects_v2(Bucket=bucket, Prefix='out/orders/').get('Contents', []):
        body = io.BytesIO(s3.get_object(Bucket=bucket, Key=item['Key'])['Body'].read())
        frame = pl.read_parquet(body) if file_type == 'parquet' else pl.read_csv(body)
        frames.append(frame.drop('_mage_created_at', '_mage_updated_at'))
    return frames


SCHEMA = {'properties': {
    'n': {'type': ['null', 'integer']},
    'text': {'type': ['null', 'string']},
    'record': {'type': ['null', 'object']},
}}
BATCHES = [
    [{'record': {'n': 2**53 + 1, 'text': 'a', 'record': {'a': 1}}},
     {'record': {'n': None, 'text': None, 'record': None}}],
    [{'record': {'n': -(2**63), 'text': 'ñ', 'record': {'a': None}}}],
]


@pytest.mark.parametrize('file_type', ['parquet', 'csv'])
def test_destination_keeps_every_batch(connector_config, s3, bucket, file_type, tmp_path):
    """
    Each batch is a file named after the time it was written. Names had one-second
    resolution, so batches written within the same second replaced each other.
    """
    for batch in BATCHES:
        write_with_engine(connector_config, file_type, SCHEMA, [r['record'] for r in batch],
                          tmp_path)

    frames = written(s3, bucket, file_type)
    assert len(frames) == 2
    rows = sorted(pl.concat(frames, how='vertical').to_dicts(), key=lambda r: str(r['n']))
    if file_type == 'csv':
        # CSV files hold nested values as JSON text; they were Python reprs.
        records = ['{"a": 1}', None, '{"a": null}']
    else:
        records = [{'a': 1}, None, {'a': None}]
    expected = [
        {'n': -(2**63), 'text': 'ñ', 'record': records[2]},
        {'n': 2**53 + 1, 'text': 'a', 'record': records[0]},
        {'n': None, 'text': None, 'record': records[1]},
    ]
    assert rows == expected


def test_source_to_destination(connector_config, s3, bucket, tmp_path):
    """Records the source reads are written by the destination with the same values."""
    body = io.BytesIO()
    FRAME.select(FLAT + ['record']).write_parquet(body)
    s3.put_object(Bucket=bucket, Key='orders/part-0.parquet', Body=body.getvalue())
    types, records = read_source(dict(connector_config, prefix='orders/'), tmp_path)
    schema = {'properties': {name: {'type': ['null', t]} for name, t in types.items()}}

    write_with_engine(connector_config, 'parquet', schema, records, tmp_path)

    [frame] = written(s3, bucket, 'parquet')
    assert frame.to_dicts() == records
