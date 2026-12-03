"""
The DynamoDB Singer source on the engine beyond the Python program's recordings: the
attributes outside the key, discovered and read (I-750); values of every type (I-749);
tables of several pages with only the selected attributes asked for; the connection test
(DescribeEndpoints failed on DynamoDB Local); the endpoint from the environment; a table that
cannot be described.
"""
import json
import os
import subprocess

from integration_tests.dynamodb.test_singer_source_parity import fill
from integration_tests.postgres.test_integrations import singer_binary


def run(config, arguments, env=None, timeout=300):
    return subprocess.run([str(singer_binary()), 'singer', 'source', 'dynamodb',
                           '--config_json', json.dumps(config), *map(str, arguments)],
                          capture_output=True, text=True, timeout=timeout,
                          env=None if env is None else {**os.environ, **env})


def settings(dynamodb_url, **extra):
    return dict(aws_access_key_id='mage', aws_secret_access_key='mage-secret',
                aws_region='us-west-2', aws_endpoint=dynamodb_url, **extra)


def discover(config, tables):
    found = run(config, ['--discover', '--selected_streams_json', json.dumps(tables)])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    return json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])


def select(catalog, path, columns=None):
    for entry in catalog['streams']:
        for item in entry['metadata']:
            breadcrumb = item['breadcrumb']
            item['metadata']['selected'] = (
                not breadcrumb or columns is None or breadcrumb[-1] in columns)
    path.write_text(json.dumps(catalog))
    return path


def records(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line)['record'] for line in result.stdout.splitlines()
            if line.startswith('{"type": "RECORD"')]


def test_every_attribute_is_discovered_and_read_as_its_value(dynamodb, dynamodb_url,
                                                              tmp_path):
    table = fill(dynamodb)
    config = settings(dynamodb_url)
    catalog = discover(config, [table])
    properties = catalog['streams'][0]['schema']['properties']
    assert properties == {
        'id': {'type': ['number']}, 'at': {'type': ['string']},
        'name': {'type': ['null', 'string']}, 'price': {'type': ['null', 'number']},
        'big': {'type': ['null', 'number']}, 'flag': {'type': ['null', 'boolean']},
        'nothing': {'type': ['null', 'string']}, 'blob': {'type': ['null', 'string']},
        # Sets and lists of one type say their items' (a list of maps: JSONB[]).
        'tags': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
        'nums': {'type': ['null', 'array'], 'items': {'type': ['null', 'number']}},
        'blobs': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
        'list': {'type': ['null', 'array']},
        'map': {'type': ['null', 'object']},
    }
    rows = records(run(config, ['--catalog', select(catalog, tmp_path / 'c.json')]))
    assert len(rows) == 250
    full = next(r for r in rows if r['id'] == 5)
    assert full == {
        'id': 5, 'at': '2024-01-06', 'name': 'item 5 ñ', 'price': 5.25,
        'big': 123456789012345678901234567890, 'flag': False, 'nothing': None,
        'blob': 'AP8F', 'tags': ['a', 'b'], 'nums': [1, 2.5], 'blobs': ['eA=='],
        'list': ['x', 3, {'k': 'v'}], 'map': {'a': -1, 'b': [False]},
    }
    sparse = next(r for r in rows if r['id'] == 1)
    assert sparse['name'] is None and sparse['at'] == '2024-01-02'


def test_tables_of_several_pages_read_only_the_selected_attributes(dynamodb, dynamodb_url,
                                                                   tmp_path):
    table = dynamodb.make_table('wide', [('id', 'HASH')], [('id', 'N')])
    pad = 'x' * 2000
    # About 6 MB: several 1 MB pages.
    for start in range(0, 3000, 25):
        dynamodb.batch_write_item(RequestItems={table: [
            {'PutRequest': {'Item': {'id': {'N': str(i)}, 'pad': {'S': pad},
                                     'n': {'N': str(i * 2)}}}}
            for i in range(start, start + 25)]})
    config = settings(dynamodb_url)
    catalog = discover(config, [table])
    path = select(catalog, tmp_path / 'c.json', columns={'id', 'n'})
    rows = records(run(config, ['--catalog', path]))
    assert len(rows) == 3000
    assert sorted(r['id'] for r in rows) == list(range(3000))
    assert all(set(r) == {'id', 'n'} and r['n'] == r['id'] * 2 for r in rows)


def test_discovery_samples_the_first_items_and_index_keys_may_be_null(dynamodb, dynamodb_url):
    table = f'indexed_{os.urandom(4).hex()}'
    dynamodb.create_table(
        TableName=table, BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'},
                              {'AttributeName': 'email', 'AttributeType': 'S'}],
        GlobalSecondaryIndexes=[{
            'IndexName': 'by_email',
            'KeySchema': [{'AttributeName': 'email', 'KeyType': 'HASH'}],
            'Projection': {'ProjectionType': 'KEYS_ONLY'}}])
    try:
        for i in range(30):
            item = {'id': {'S': f'u{i:02d}'}, 'late': {'N': str(i)}} if i >= 20 else \
                {'id': {'S': f'u{i:02d}'}}
            dynamodb.put_item(TableName=table, Item=item)
        every = discover(settings(dynamodb_url, discover_sample_size=0), [table])
        properties = every['streams'][0]['schema']['properties']
        # The index's key is defined but not in every item: it may be null.
        assert properties == {'id': {'type': ['string']},
                              'email': {'type': ['null', 'string']},
                              'late': {'type': ['null', 'number']}}
        one = discover(settings(dynamodb_url, discover_sample_size=1), [table])
        # One item read: `late` is found only if that item has it.
        assert set(one['streams'][0]['schema']['properties']) <= {'id', 'email', 'late'}
        assert {'id', 'email'} <= set(one['streams'][0]['schema']['properties'])
    finally:
        dynamodb.delete_table(TableName=table)


def test_the_connection_test_and_the_stream_list(dynamodb, dynamodb_url):
    table = fill(dynamodb)
    config = settings(dynamodb_url)
    checked = run(config, ['--test_connection'])
    assert checked.returncode == 0, checked.stdout[-2000:] + checked.stderr[-2000:]
    listed = run(config, ['--discover', '--discover_streams'])
    assert listed.returncode == 0, listed.stderr[-2000:]
    names = json.loads(listed.stdout[listed.stdout.index('['):listed.stdout.rindex(']') + 1])
    assert {'stream': table, 'tap_stream_id': table} in names


def test_the_endpoint_comes_from_the_environment(dynamodb, dynamodb_url):
    table = fill(dynamodb)
    config = settings(dynamodb_url)
    del config['aws_endpoint']
    found = run(config, ['--discover', '--selected_streams_json', json.dumps([table])],
                env={'AWS_ENDPOINT_URL_DYNAMODB': dynamodb_url})
    assert found.returncode == 0, found.stderr[-2000:]
    assert f'"tap_stream_id": "{table}"' in found.stdout


def test_a_table_that_cannot_be_described_is_left_out_and_said(dynamodb, dynamodb_url):
    table = fill(dynamodb)
    found = run(settings(dynamodb_url),
                ['--discover', '--selected_streams_json', json.dumps([table, 'missing_table'])])
    assert found.returncode == 0, found.stderr[-2000:]
    assert f'"tap_stream_id": "{table}"' in found.stdout
    assert '"tap_stream_id": "missing_table"' not in found.stdout
    assert 'Table missing_table could not be described, skipping' in found.stderr
