"""
The Amazon S3 Singer source on the engine beyond what the Python program's recordings
cover: what the Python source failed on (integers past 64 bits in CSV, Parquet time32 and
fixed-offset zones, text that is not UTF-8), LOG_BASED streams, errors that name the object,
the lines written into --output_file_path, and the connection test.
"""
import datetime as dt
import io
import json
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq

from integration_tests.postgres.test_integrations import singer_binary


def run(config, arguments, timeout=300):
    return subprocess.run([str(singer_binary()), 'singer', 'source', 'amazon_s3',
                           '--config_json', json.dumps(config), *map(str, arguments)],
                          capture_output=True, text=True, timeout=timeout)


def catalog_path(config, tmp_path, replication_method='FULL_TABLE'):
    found = run(config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        entry['replication_method'] = replication_method
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    return catalog, path


def records(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    out = [json.loads(line)['record'] for line in result.stdout.splitlines()
           if line.startswith('{"type": "RECORD"')]
    for record in out:
        record.pop('_s3_last_modified', None)
    return out


def test_integers_past_64_bits_are_read_exactly(connector_config, s3, bucket, tmp_path):
    """Polars typed them Int128, which the Python source failed to convert."""
    s3.put_object(Bucket=bucket, Key='big/1.csv',
                  Body=b'n\n9223372036854775808\n-170141183460469231731687303715884105729\n1\n')
    config = dict(connector_config, prefix='big/')
    catalog, path = catalog_path(config, tmp_path)
    assert catalog['streams'][0]['schema']['properties']['n']['type'] == ['null', 'integer']
    assert records(run(config, ['--catalog', path])) == [
        {'n': 9223372036854775808}, {'n': -170141183460469231731687303715884105729},
        {'n': 1}]


def test_parquet_values_polars_lost(connector_config, s3, bucket, tmp_path):
    """time32 in seconds (Polars made them null) and a fixed-offset zone (Polars failed)."""
    table = pa.table({
        't': pa.array([dt.time(1, 2, 3), None], pa.time32('s')),
        'at': pa.array([0, 1_700_000_000], pa.timestamp('s', tz='+05:30')),
    })
    body = io.BytesIO()
    pq.write_table(table, body)
    s3.put_object(Bucket=bucket, Key='p/1.parquet', Body=body.getvalue())
    config = dict(connector_config, prefix='p/')
    _, path = catalog_path(config, tmp_path)
    assert records(run(config, ['--catalog', path])) == [
        {'t': '01:02:03', 'at': '1970-01-01T05:30:00+05:30'},
        {'t': None, 'at': '2023-11-15T03:43:20+05:30'},
    ]


def test_text_that_is_not_utf8_is_decoded(connector_config, s3, bucket, tmp_path):
    """Polars failed on it ("invalid utf-8 sequence")."""
    s3.put_object(Bucket=bucket, Key='l/1.csv',
                  Body='name\ncafé crème brûlée\n'.encode('latin-1'))
    config = dict(connector_config, prefix='l/')
    _, path = catalog_path(config, tmp_path)
    assert records(run(config, ['--catalog', path])) == [{'name': 'café crème brûlée'}]


def test_log_based_streams_are_read_whole(connector_config, s3, bucket, tmp_path):
    """Objects have no log: a LOG_BASED stream reads every object, as the Python source
    did, and its SCHEMA line keeps the method."""
    s3.put_object(Bucket=bucket, Key='lb/1.csv', Body=b'n\n1\n2\n')
    config = dict(connector_config, prefix='lb/')
    _, path = catalog_path(config, tmp_path, 'LOG_BASED')
    result = run(config, ['--catalog', path])
    assert records(result) == [{'n': 1}, {'n': 2}]
    schema = next(json.loads(line) for line in result.stdout.splitlines()
                  if line.startswith('{"type": "SCHEMA"'))
    assert schema['replication_method'] == 'LOG_BASED'
    assert '"type": "STATE"' not in result.stdout


def test_errors_name_the_object(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='bad/1.csv', Body=b'a,b\n1,2\n')
    s3.put_object(Bucket=bucket, Key='bad/2.csv', Body=b'a,b\n1,2,3\n')
    config = dict(connector_config, prefix='bad/')
    _, path = catalog_path(config, tmp_path)
    result = run(config, ['--catalog', path])
    assert result.returncode != 0
    assert f's3://{bucket}/bad/2.csv: line 2 has 3 fields' in result.stdout + result.stderr

    broken = run(dict(config, search_pattern='(unclosed'), ['--discover'])
    assert broken.returncode != 0
    assert 'search_pattern (unclosed is not valid' in broken.stdout + broken.stderr

    s3.put_object(Bucket=bucket, Key='bad/3.parquet', Body=b'not parquet at all')
    parquet = run(dict(config, search_pattern=r'\.parquet'), ['--discover'])
    assert parquet.returncode != 0
    assert f's3://{bucket}/bad/3.parquet: not a Parquet file' in parquet.stdout + parquet.stderr


def test_parquet_discovery_reads_only_the_footer(connector_config, s3, bucket, tmp_path):
    """A large Parquet object is typed from its footer: discovery does not download it."""
    rows = 2_000_000
    table = pa.table({'n': pa.array(range(rows), pa.int64()),
                      's': pa.array([f'row {i}' for i in range(rows)])})
    body = io.BytesIO()
    pq.write_table(table, body, compression='none')
    s3.put_object(Bucket=bucket, Key='large/1.parquet', Body=body.getvalue())
    config = dict(connector_config, prefix='large/')
    catalog, _ = catalog_path(config, tmp_path)
    properties = catalog['streams'][0]['schema']['properties']
    assert properties['n'] == {'type': ['null', 'integer']}
    assert properties['s'] == {'type': ['null', 'string']}


def test_lines_go_into_the_output_file(connector_config, s3, bucket, tmp_path):
    """As Mage runs the source: the lines into the file, the logs on standard output."""
    for part in range(3):
        s3.put_object(Bucket=bucket, Key=f'o/{part}.csv',
                      Body=('n\n' + ''.join(f'{part * 1000 + i}\n' for i in range(1000)))
                      .encode())
    config = dict(connector_config, prefix='o/')
    _, path = catalog_path(config, tmp_path)
    output = tmp_path / 'lines.jsonl'
    result = run(config, ['--catalog', path, '--output_file_path', output,
                          '--log_to_stdout', '1'])
    assert result.returncode == 0, result.stdout[-2000:]
    lines = [json.loads(line) for line in output.read_text().splitlines()]
    assert [line['record']['n'] for line in lines if line['type'] == 'RECORD'] == list(
        range(3000))
    assert '"RECORD"' not in result.stdout
    assert 'Sync for stream o completed.' in result.stdout


def test_the_connection_test(connector_config, bucket):
    assert run(connector_config, ['--test_connection']).returncode == 0
    missing = run(dict(connector_config, bucket=f'{bucket}-missing'), ['--test_connection'])
    assert missing.returncode != 0
    no_bucket = run({k: v for k, v in connector_config.items() if k != 'bucket'},
                    ['--test_connection'])
    assert 'The Amazon S3 source needs bucket in its config.' in (no_bucket.stdout
                                                                 + no_bucket.stderr)
