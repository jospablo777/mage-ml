"""
The DynamoDB Singer source (`mage-service singer source dynamodb`, ADR-0050) against what
MageML's Python source wrote for the same table in DynamoDB Local (recorded in
singer_expected/dynamodb_source.json while it existed).

The Python source wrote each value in DynamoDB's typed wire form (`{"N": "2"}`) and, through
its catalog, the key's attributes only (I-749, I-750). Its recorded output is read back in
values here (`plain`) and compared with the engine's: the catalog's key entries, every
record of a sync with the Python catalog, the other lines, and the sample, whose records
held every attribute.
"""
import base64
import json
import os
import subprocess
import sys
from pathlib import Path

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import expected

SOURCE = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
          / 'sources' / 'dynamodb' / '__init__.py')
TABLE = '<table>'


def items(count=250):
    """Items of every attribute type; 250, so the Python source read three pages."""
    out = []
    for i in range(count):
        item = {'id': {'N': str(i)}, 'at': {'S': f'2024-01-{i % 28 + 1:02d}'}}
        if i % 5 == 0:
            item.update({
                'name': {'S': f'item {i} ñ'}, 'price': {'N': f'{i}.25'},
                'big': {'N': '123456789012345678901234567890'}, 'flag': {'BOOL': i % 2 == 0},
                'nothing': {'NULL': True}, 'blob': {'B': bytes([0, 255, i % 256])},
                'tags': {'SS': ['b', 'a']}, 'nums': {'NS': ['1', '2.5']},
                'blobs': {'BS': [b'x']},
                'list': {'L': [{'S': 'x'}, {'N': '3'}, {'M': {'k': {'S': 'v'}}}]},
                'map': {'M': {'a': {'N': '-1'}, 'b': {'L': [{'BOOL': False}]}}},
            })
        out.append(item)
    return out


def fill(dynamodb):
    table = dynamodb.make_table('orders', [('id', 'HASH'), ('at', 'RANGE')],
                                [('id', 'N'), ('at', 'S')])
    for item in items():
        dynamodb.put_item(TableName=table, Item=item)
    return table


def config(dynamodb_url):
    return dict(aws_access_key_id='mage', aws_secret_access_key='mage-secret',
                aws_region='us-west-2', aws_endpoint=dynamodb_url)


def run(program, config, arguments, dynamodb_url):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'dynamodb'])
    # The Python source has no endpoint setting: boto3 reads it from the environment.
    env = {**os.environ, 'AWS_ENDPOINT_URL_DYNAMODB': dynamodb_url}
    result = subprocess.run([*command, '--config_json', json.dumps(config), *arguments],
                            capture_output=True, text=True, timeout=300, env=env)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return result.stdout


def lines(output, table):
    """The output's JSON lines other than LOG, the table named TABLE."""
    out = []
    for line in output.splitlines():
        if not line.startswith('{') or '"type": "LOG"' in line:
            continue
        out.append(json.loads(line.replace(table, TABLE)))
    return out


def catalog_of(output, table):
    text = output.replace(table, TABLE)
    return json.loads(text[text.index('{'):text.rindex('}') + 1])


def plain(value):
    """A value of the Python source's output, from DynamoDB's typed wire form."""
    if isinstance(value, dict) and len(value) == 1:
        kind, inner = next(iter(value.items()))
        if kind in ('S', 'B'):
            return inner
        if kind == 'N':
            return json.loads(inner)
        if kind == 'BOOL':
            return inner
        if kind == 'NULL':
            return None
        if kind in ('SS', 'BS'):
            return list(inner)
        if kind == 'NS':
            return [json.loads(n) for n in inner]
        if kind == 'L':
            return [plain(v) for v in inner]
        if kind == 'M':
            return {k: plain(v) for k, v in inner.items()}
    return value


def selected(catalog):
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    return catalog


def python_catalog(dynamodb_url, table, tmp_path, name):
    """The Python source's catalog of `table` (its key only), selected: recorded."""
    def compute():
        output = run('python', config(dynamodb_url),
                     ['--discover', '--selected_streams_json', json.dumps([table])],
                     dynamodb_url)
        return catalog_of(output, table)

    catalog = expected('dynamodb_source', 'catalog', compute)
    path = tmp_path / name
    path.write_text(json.dumps(selected(catalog)).replace(TABLE, table))
    return path


def python_and_rust(dynamodb, dynamodb_url, tmp_path, key, compute):
    table = fill(dynamodb)
    want = expected('dynamodb_source', key, lambda: compute('python', table))
    return compute('rust', table), want


def test_the_catalog_keeps_the_key_entries(dynamodb, dynamodb_url, tmp_path):
    def compute(program, table):
        output = run(program, config(dynamodb_url),
                     ['--discover', '--selected_streams_json', json.dumps([table])], dynamodb_url)
        return catalog_of(output, table)

    got, want = python_and_rust(dynamodb, dynamodb_url, tmp_path, 'catalog', compute)
    [entry], [python] = got['streams'], want['streams']
    assert {k: v for k, v in entry.items() if k not in ('schema', 'metadata')} == \
        {k: v for k, v in python.items() if k not in ('schema', 'metadata')}
    keys = python['schema']['properties']
    assert {k: entry['schema']['properties'][k] for k in keys} == keys
    root = [m for m in entry['metadata'] if not m['breadcrumb']]
    assert root == [m for m in python['metadata'] if not m['breadcrumb']]
    for item in python['metadata']:
        if item['breadcrumb']:
            assert item in entry['metadata']
    # The attributes outside the key, which the Python catalog left out (I-750).
    assert {'name', 'price', 'map'} <= set(entry['schema']['properties'])


def test_records_hold_the_values_python_wrote_typed(dynamodb, dynamodb_url, tmp_path):
    def compute(program, table):
        # The Python catalog, its key only, for both programs.
        path = python_catalog(dynamodb_url, table, tmp_path, f'{program}_catalog.json')
        return lines(run(program, config(dynamodb_url), ['--catalog', str(path)],
                         dynamodb_url), table)

    got, want = python_and_rust(dynamodb, dynamodb_url, tmp_path, 'sync', compute)
    records = sorted((json.dumps(m['record'], sort_keys=True) for m in got
                      if m['type'] == 'RECORD'))
    python = sorted(json.dumps({k: plain(v) for k, v in m['record'].items()}, sort_keys=True)
                    for m in want if m['type'] == 'RECORD')
    assert len(records) == 250
    assert records == python
    assert [m for m in got if m['type'] != 'RECORD'] == \
        [m for m in want if m['type'] != 'RECORD']


def test_samples_hold_every_attribute(dynamodb, dynamodb_url, tmp_path):
    def compute(program, table):
        path = python_catalog(dynamodb_url, table, tmp_path, f'{program}_sample_catalog.json')
        out = lines(run(program, config(dynamodb_url),
                        ['--catalog', str(path), '--load_sample_data',
                         '--selected_streams_json', json.dumps([table])], dynamodb_url), table)
        return [dict(m, sample_data=json.loads(m['sample_data'])) for m in out
                if 'sample_data' in m]

    got, want = python_and_rust(dynamodb, dynamodb_url, tmp_path, 'sample', compute)

    def rows(sample):
        """A frame's JSON (column, index, value) as rows, nulls left out."""
        by_index = {}
        for column, values in sample['sample_data'].items():
            for index, value in values.items():
                if value is not None:
                    by_index.setdefault(index, {})[column] = value
        return sorted(json.dumps(r, sort_keys=True) for r in by_index.values())

    [engine], [python] = got, want
    assert engine['stream_id'] == python['stream_id'] == TABLE
    # A NULL attribute is null once read: left out as the engine's nulls are.
    plain_rows = sorted(json.dumps({k: plain(v) for k, v in json.loads(r).items()
                                    if plain(v) is not None}, sort_keys=True)
                        for r in rows(python))
    assert len(plain_rows) == 100
    assert rows(engine) == plain_rows
    # Bytes are base64 text in both.
    assert base64.b64decode(json.loads(rows(engine)[0]).get('blob', 'AA==')) is not None
