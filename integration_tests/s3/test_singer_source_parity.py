"""
The Amazon S3 Singer source (`mage-service singer source amazon_s3`, ADR-0050) against what
MageML's Python source wrote for the same objects, catalog and state (recorded in
singer_expected/amazon_s3_source.json while it existed): the discovered catalog, and every
SCHEMA, RECORD and STATE line with its keys sorted and its numbers as their text. Each
object's time (`_s3_last_modified`) is a run's own and is replaced by a placeholder.

CSV is typed as Polars typed it for the Python source (every value of the file read);
Parquet's values as pandas and simplejson wrote them. Objects by prefix and pattern, the
stream named after the folder, table_configs, INCREMENTAL syncs by the objects' time,
selected columns, counts and samples. (What the Python source failed on is in
test_singer_source.py.)
"""
import datetime as dt
import decimal
import io
import json
import subprocess
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import expected

SOURCE = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
          / 'sources' / 'amazon_s3' / '__init__.py')
MODIFIED = '_s3_last_modified'

# Every rule of the CSV types: quoted values typed as unquoted ones, "" as text, a blank
# line and a short row as nulls, repeated and empty header names, floats in Polars' forms.
CSV_RULES = (
    'id,n,f,b,t,plus,qe,none,sp,dup,dup,\n'
    '1,7,1.5,true,x,1,"",, 1,a,b,\n'
    '2,-2,2,FALSE,"a,b",+3,1,,2 ,c,d,\n'
    '3,"007",1e3,"True","multi\nline",4,x,,3,e,f,\n'
    '\n'
    '4,8,.5,,"q""q",5,y,,4\n'
    '5,9,-NaN,false,,6,z,,5,g,h,\n'
    '6,10,+inf,TRUE,ñ,7,w,,6,i,j,\n'
    '7,9223372036854775807,1.7976931348623157e309,true,"",8,v,,7,k,l,\n'
)


def parquet_bytes():
    """A column of each Arrow type a Parquet file holds, nested ones too."""
    utc = dt.timezone.utc
    table = pa.table({
        'i8': pa.array([1, None, -128], pa.int8()),
        'u64': pa.array([2**64 - 1, None, 0], pa.uint64()),
        'f16': pa.array([1.5, None, 2.0], pa.float16()),
        'f32': pa.array([0.1, float('nan'), None], pa.float32()),
        'f64': pa.array([1e16, float('inf'), 2.5], pa.float64()),
        'b': pa.array([True, None, False]),
        's': pa.array(['ñ "q"', None, ''], pa.large_string()),
        'dict': pa.array(['x', None, 'y']).dictionary_encode(),
        'bin': pa.array([b'abc', None, b'\xff\x00'], pa.binary()),
        'fbin': pa.array([b'ab', None, b'cd'], pa.binary(2)),
        'd32': pa.array([dt.date(2024, 2, 29), None, dt.date(1, 1, 1)], pa.date32()),
        'd64': pa.array([dt.datetime(2024, 2, 29), None, dt.datetime(1970, 1, 1)],
                        pa.date64()),
        'ts_ms': pa.array([dt.datetime(2024, 1, 1, 1, 2, 3, 456000), None,
                           dt.datetime(2024, 1, 1)], pa.timestamp('ms')),
        'ts_us': pa.array([dt.datetime(2024, 1, 1, 1, 2, 3, 456789), None,
                           dt.datetime(1900, 1, 1)], pa.timestamp('us')),
        'ts_ns': pa.array([1704070923456789123, None, 1704067200000000005], pa.timestamp('ns')),
        'ts_ns_us': pa.array([1704070923456789000, None, 0], pa.timestamp('ns')),
        'ts_utc': pa.array([dt.datetime(2024, 1, 1, 1, 2, 3, tzinfo=utc), None,
                            dt.datetime(2024, 1, 1, tzinfo=utc)], pa.timestamp('us', tz='UTC')),
        'ts_ny': pa.array([dt.datetime(2024, 7, 1, 12, tzinfo=utc), None,
                           dt.datetime(2024, 1, 1, tzinfo=utc)],
                          pa.timestamp('us', tz='America/New_York')),
        't64': pa.array([dt.time(1, 2, 3, 456789), None, dt.time(23, 59, 59)], pa.time64('us')),
        't64ns': pa.array([3723456789123, None, 0], pa.time64('ns')),
        'dur': pa.array([dt.timedelta(days=1, seconds=3, microseconds=5), None,
                         dt.timedelta(seconds=-1)], pa.duration('us')),
        'dur_ms': pa.array([1500, None, -86400000], pa.duration('ms')),
        'dur_ns': pa.array([1000000001, None, -5], pa.duration('ns')),
        'dur_ns_whole': pa.array([86400000000000, None, 3000], pa.duration('ns')),
        'dec': pa.array([decimal.Decimal('1.50'), None, decimal.Decimal('-0.01')],
                        pa.decimal128(10, 2)),
        'dec0': pa.array([decimal.Decimal('12345678901234567890'), None, decimal.Decimal('0')],
                         pa.decimal128(38, 0)),
        'dec_small': pa.array([decimal.Decimal('0.000000100'), None,
                               decimal.Decimal('0.000000000')], pa.decimal128(12, 9)),
        'list': pa.array([[1, None], None, []], pa.list_(pa.int64())),
        'llist': pa.array([['a'], None, []], pa.large_list(pa.string())),
        'flist': pa.array([[0.5, float('nan')], None, [1.0, 2.0]], pa.list_(pa.float64(), 2)),
        'struct': pa.array([{'a': 1, 'at': dt.datetime(2024, 1, 1), 'd': decimal.Decimal('1.5')},
                            None, {'a': None, 'at': None, 'd': None}],
                           pa.struct([('a', pa.int64()), ('at', pa.timestamp('us')),
                                      ('d', pa.decimal128(5, 1))])),
        'map': pa.array([[('k', 1)], None, []], pa.map_(pa.string(), pa.int64())),
        'nested': pa.array([[{'x': [dt.date(2024, 1, 1)]}], None, [None]],
                           pa.list_(pa.struct([('x', pa.list_(pa.date32()))]))),
        'nulls': pa.array([None, None, None], pa.null()),
        'allnull_int': pa.array([None, None, None], pa.int64()),
    })
    body = io.BytesIO()
    pq.write_table(table, body)
    return body.getvalue()


def run(program, config, arguments, timeout=600):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'amazon_s3'])
    return subprocess.run([*command, '--config_json', json.dumps(config), *arguments],
                          capture_output=True, text=True, timeout=timeout)


def number(text):
    return f'#number:{text}'


def scrub(value):
    if isinstance(value, dict):
        return {k: (f'<{k}>' if k == MODIFIED and v is not None else scrub(v))
                for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def data_lines(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    lines = []
    for line in result.stdout.splitlines():
        if line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"')):
            # Numbers as their text (1.50 is not 1.5), as canonical() keeps them.
            message = json.loads(line, parse_float=number, parse_int=number,
                                 parse_constant=number)
            lines.append(json.dumps(scrub(message), sort_keys=True, ensure_ascii=False))
    return lines


def discovered(program, config):
    found = run(program, config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    text = found.stdout
    return json.loads(text[text.index('{'):text.rindex('}') + 1])


def selected(catalog, tmp_path, program, replication_method='FULL_TABLE', columns=None):
    for entry in catalog['streams']:
        entry['replication_method'] = replication_method
        if replication_method == 'INCREMENTAL':
            entry['replication_key'] = MODIFIED
            entry['bookmark_properties'] = [MODIFIED]
        for item in entry['metadata']:
            breadcrumb = item['breadcrumb']
            item['metadata']['selected'] = (
                not breadcrumb or columns is None or breadcrumb[1] in columns)
    path = tmp_path / f'catalog_{program}_{replication_method}.json'
    path.write_text(json.dumps(catalog))
    return path


def check(key, compute):
    """The engine's value as the Python source made it."""
    want = expected('amazon_s3_source', key, lambda: compute('python'))
    assert compute('rust') == want


def sync(program, config, tmp_path, **options):
    catalog = discovered(program, config)
    path = selected(catalog, tmp_path, program, **options)
    return dict(catalog=catalog['streams'],
                lines=data_lines(run(program, config, ['--catalog', str(path)])))


def test_csv_types_and_values(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='rules/part-0.csv', Body=CSV_RULES.encode())
    config = dict(connector_config, prefix='rules/')
    check('csv_rules', lambda program: sync(program, config, tmp_path))


def test_csv_with_a_byte_order_mark_and_crlf(connector_config, s3, bucket, tmp_path):
    body = '﻿a,b\r\n1,x\r\n2,"y\r\nz"\r\n'.encode()
    s3.put_object(Bucket=bucket, Key='bom/part.csv', Body=body)
    config = dict(connector_config, prefix='bom/')
    check('csv_bom_crlf', lambda program: sync(program, config, tmp_path))


def test_parquet_types_and_values(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='typed/part-0.parquet', Body=parquet_bytes())
    config = dict(connector_config, prefix='typed/')
    check('parquet_types', lambda program: sync(program, config, tmp_path))


def test_objects_by_prefix_and_pattern(connector_config, s3, bucket, tmp_path):
    """Empty objects are skipped; the pattern is searched in the key; the stream is named
    after the first object's folders, and its columns are that object's."""
    s3.put_object(Bucket=bucket, Key='lake/orders/2024/a.csv', Body=b'n,s\n1,x\n')
    s3.put_object(Bucket=bucket, Key='lake/orders/2024/b.csv', Body=b'n,s,extra\n2,y,e\n')
    s3.put_object(Bucket=bucket, Key='lake/orders/2024/c.parquet', Body=parquet_bytes())
    s3.put_object(Bucket=bucket, Key='lake/orders/2024/empty.csv', Body=b'')
    s3.put_object(Bucket=bucket, Key='lake/orders/2024/notes.txt', Body=b'n\n99\n')
    s3.put_object(Bucket=bucket, Key='lake/other/z.csv', Body=b'n\n7\n')

    def compute(program):
        return dict(
            csv_only=sync(program, dict(connector_config, prefix='lake/orders',
                                        search_pattern=r'\.csv$'), tmp_path),
            every_object=sync(program, dict(connector_config, prefix='lake/'), tmp_path),
            partial_name=sync(program, dict(connector_config, prefix='lake/oth'), tmp_path),
            forced_csv=sync(program, dict(connector_config, prefix='lake/orders/2024/n',
                                          file_type='csv'), tmp_path),
            text_first=sync(program, dict(connector_config, prefix='lake/orders/2024/',
                                          search_pattern='notes|z'), tmp_path),
        )

    check('prefix_and_pattern', compute)


def test_table_configs(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='a/1.csv', Body=b'n\n1\n2\n')
    s3.put_object(Bucket=bucket, Key='b/1.csv', Body=b'name,score\nx,0.5\n')
    s3.put_object(Bucket=bucket, Key='b/2.json', Body=b'{"name": "y"}\n')
    config = dict(connector_config, table_configs=[
        dict(prefix='a/', search_pattern=None, table_name='alpha'),
        dict(prefix='b/', search_pattern=r'\.csv', table_name='beta'),
        dict(prefix='c/', search_pattern=None, table_name='nothing'),
        dict(prefix='a/', table_name='incomplete'),
    ])
    check('table_configs', lambda program: sync(program, config, tmp_path))


def test_selected_columns(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='sel/1.csv', Body=b'a,b,c\n1,2,3\n')
    config = dict(connector_config, prefix='sel/')
    check('selected_columns',
          lambda program: sync(program, config, tmp_path, columns=['c', 'a']))


def test_incremental_syncs_read_newer_objects(connector_config, s3, bucket, tmp_path):
    """A first run writes a STATE after each record; the next, from its state, reads only
    the objects modified after it."""
    def compute(program):
        prefix = f'inc_{program}/'
        config = dict(connector_config, prefix=prefix)
        for part in range(2):
            s3.put_object(Bucket=bucket, Key=f'{prefix}{part}.csv',
                          Body=f'n\n{part * 10}\n{part * 10 + 1}\n'.encode())
            time.sleep(1.1)
        catalog = discovered(program, config)
        path = selected(catalog, tmp_path, program, 'INCREMENTAL')
        first = run(program, config, ['--catalog', str(path)])
        state = [json.loads(line) for line in first.stdout.splitlines()
                 if line.startswith('{"type": "STATE"')][-1]['value']
        time.sleep(1.1)
        s3.put_object(Bucket=bucket, Key=f'{prefix}2.csv', Body=b'n\n20\n')
        second = run(program, config, ['--catalog', str(path), '--state_json',
                                       json.dumps(state)])
        unchanged = run(program, config, ['--catalog', str(path), '--state_json',
                                          json.dumps([json.loads(line) for line in
                                                      second.stdout.splitlines()
                                                      if line.startswith('{"type": "STATE"')]
                                                     [-1]['value'])])
        def named(result):
            return [line.replace(prefix[:-1], '<stream>') for line in data_lines(result)]

        return dict(first=named(first), second=named(second), unchanged=named(unchanged))

    check('incremental', compute)


def test_counts_and_samples(connector_config, s3, bucket, tmp_path):
    s3.put_object(Bucket=bucket, Key='s/1.csv', Body=b'n,s,f\n1,x,0.5\n2,,\n')
    s3.put_object(Bucket=bucket, Key='s/2.csv', Body=b'n,s,f\n3,y,1.5\n')
    config = dict(connector_config, prefix='s/')

    def compute(program):
        catalog = discovered(program, config)
        path = selected(catalog, tmp_path, program, columns=['n'])
        stream = catalog['streams'][0]['tap_stream_id']
        counts = run(program, config, ['--catalog', str(path), '--count_records',
                                       '--selected_streams_json', json.dumps([stream])])
        assert counts.returncode == 0, counts.stderr[-3000:]
        sample = run(program, config, ['--catalog', str(path), '--load_sample_data',
                                       '--selected_streams_json', json.dumps([stream])])
        assert sample.returncode == 0, sample.stderr[-3000:]
        samples = [scrub(json.loads(line)) for line in sample.stdout.splitlines()
                   if '"SAMPLE_DATA"' in line]
        for line in samples:
            frame = json.loads(line['sample_data'])
            frame[MODIFIED] = {k: '<time>' for k in frame.get(MODIFIED, {})}
            line['sample_data'] = frame
        return dict(counts=json.loads(next(line for line in counts.stdout.splitlines()
                                           if line.startswith('['))),
                    samples=samples)

    check('counts_and_samples', compute)


@pytest.mark.parametrize('method', ['FULL_TABLE', 'INCREMENTAL'])
def test_many_objects(connector_config, s3, bucket, tmp_path, method):
    """Thirty objects of 500 rows: every row once, in key order."""
    for part in range(30):
        rows = ''.join(f'{part * 500 + i},row {i},{i / 7}\n' for i in range(500))
        s3.put_object(Bucket=bucket, Key=f'many/{part:03d}.csv', Body=f'n,s,f\n{rows}'.encode())
    config = dict(connector_config, prefix='many/')

    def compute(program):
        lines = sync(program, config, tmp_path, replication_method=method)['lines']
        return dict(count=len(lines), head=lines[:4], tail=lines[-3:])

    check(f'many_objects_{method}', compute)
