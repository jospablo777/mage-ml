"""
LOG_BASED DynamoDB streams on the engine (SINGER_GAPS C3; MageML's Python source read
FULL_TABLE only), against DynamoDB Local: the first sync scans the table, the next ones read
the table's DynamoDB stream from their bookmark (inserts, updates as the new item, deletes
with _mage_deleted_at), nothing when nothing changed; a table without a stream, a view
without the new image and a bookmark the stream no longer has are refused by name.
"""
import json
import uuid

import pytest

from integration_tests.dynamodb.test_singer_source import discover, run, settings


@pytest.fixture
def streamed(dynamodb):
    """A table with a DynamoDB stream (or the view given), deleted after the test."""
    made = []

    def table(view='NEW_AND_OLD_IMAGES'):
        name = f'changes_{uuid.uuid4().hex[:8]}'
        specification = ({'StreamEnabled': True, 'StreamViewType': view} if view
                         else {'StreamEnabled': False})
        dynamodb.create_table(
            TableName=name, BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'N'}],
            StreamSpecification=specification)
        made.append(name)
        return name

    yield table
    for name in made:
        dynamodb.delete_table(TableName=name)


def put(dynamodb, table, n, note):
    dynamodb.put_item(TableName=table, Item={
        'id': {'N': str(n)}, 'note': {'S': note}, 'tags': {'SS': ['a', 'b']}})


def catalog_of(config, table, tmp_path):
    catalog = discover(config, [table])
    for entry in catalog['streams']:
        entry['replication_method'] = 'LOG_BASED'
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / f'catalog_{uuid.uuid4().hex[:6]}.json'
    path.write_text(json.dumps(catalog))
    return path


def sync(config, catalog, state=None):
    arguments = ['--catalog', catalog]
    if state is not None:
        arguments += ['--state_json', json.dumps(state)]
    result = run(config, arguments)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    messages = [json.loads(line) for line in result.stdout.splitlines()
                if line.startswith('{"type": "') and '"type": "LOG"' not in line[:20]]
    return messages


def records(messages):
    return [m['record'] for m in messages if m['type'] == 'RECORD']


def last_state(messages):
    return [m['value'] for m in messages if m['type'] == 'STATE'][-1]


def test_the_table_then_its_changes_from_the_stream(dynamodb, dynamodb_url, streamed,
                                                    tmp_path):
    table = streamed()
    for n in (1, 2, 3):
        put(dynamodb, table, n, f'n{n}')
    config = settings(dynamodb_url)
    catalog = catalog_of(config, table, tmp_path)

    first = sync(config, catalog)
    schema = next(m for m in first if m['type'] == 'SCHEMA')
    assert schema['replication_method'] == 'LOG_BASED'
    assert schema['key_properties'] == ['id']
    # The changes come again on the stream's first read: upserted on the key.
    assert (schema['unique_constraints'], schema['unique_conflict_method']) == (['id'], 'UPDATE')
    assert schema['schema']['properties']['_mage_deleted_at'] == {
        'format': 'date-time', 'type': ['null', 'string']}
    assert sorted(r['id'] for r in records(first)) == [1, 2, 3]
    bookmark = last_state(first)['bookmarks'][table]
    assert bookmark['initial_full_table_complete'] is True
    assert bookmark['stream_arn'].endswith(f'table/{table}/stream/' + bookmark[
        'stream_arn'].rsplit('/', 1)[1])

    put(dynamodb, table, 4, 'new')
    dynamodb.update_item(TableName=table, Key={'id': {'N': '1'}},
                         UpdateExpression='SET note = :v',
                         ExpressionAttributeValues={':v': {'S': 'changed'}})
    dynamodb.delete_item(TableName=table, Key={'id': {'N': '2'}})
    second = sync(config, catalog, last_state(first))
    changes = records(second)
    # The stream's changes from its start: the first scan's items again (the destination
    # upserts them), then what changed since, in order.
    assert [(r['id'], r['note'], r['_mage_deleted_at'] is not None) for r in changes] == [
        (1, 'n1', False), (2, 'n2', False), (3, 'n3', False),
        (4, 'new', False), (1, 'changed', False), (2, 'n2', True)]
    assert changes[3] == {'id': 4, 'note': 'new', 'tags': ['a', 'b'],
                          '_mage_deleted_at': None}
    bookmark = last_state(second)['bookmarks'][table]
    assert len(bookmark['shard_seq_numbers']) == 1
    assert bookmark['finished_shards'] == []

    # Nothing changed: nothing read, the bookmark kept.
    third = sync(config, catalog, last_state(second))
    assert records(third) == []
    assert last_state(third)['bookmarks'][table]['shard_seq_numbers'] == \
        bookmark['shard_seq_numbers']

    put(dynamodb, table, 5, 'later')
    fourth = sync(config, catalog, last_state(third))
    assert [(r['id'], r['note']) for r in records(fourth)] == [(5, 'later')]


@pytest.mark.parametrize('view, error', [
    (None, 'which is off'),
    ('KEYS_ONLY', 'has the view KEYS_ONLY'),
])
def test_a_table_without_a_stream_of_new_images_is_refused(dynamodb, dynamodb_url, streamed,
                                                          tmp_path, view, error):
    table = streamed(view)
    put(dynamodb, table, 1, 'x')
    config = settings(dynamodb_url)
    result = run(config, ['--catalog', catalog_of(config, table, tmp_path)])
    assert result.returncode != 0
    assert error in result.stdout + result.stderr
    assert '"type": "RECORD"' not in result.stdout


def test_a_bookmark_the_stream_no_longer_has_is_refused(dynamodb, dynamodb_url, streamed,
                                                        tmp_path):
    table = streamed()
    put(dynamodb, table, 1, 'x')
    config = settings(dynamodb_url)
    catalog = catalog_of(config, table, tmp_path)
    state = last_state(sync(config, catalog))
    state['bookmarks'][table]['shard_seq_numbers'] = {
        'shardId-00000000000000000000-gone': '000000000000000000001'}
    result = run(config, ['--catalog', catalog, '--state_json', json.dumps(state)])
    assert result.returncode != 0
    assert 'no longer has the changes after the bookmark' in result.stdout + result.stderr


def test_the_tutorial_pipeline_copies_the_table_then_its_changes(
        mage_project, dynamodb, dynamodb_url, streamed, postgres_settings, schema, pg,
        monkeypatch):
    """docs/guides/dynamodb-log-based.mdx, run by Mage as its scheduler runs it."""
    import textwrap

    from integration_tests.mage_runner import run_integration_pipeline
    from integration_tests.postgres.test_integrations import (
        connection_config,
        singer_binary,
    )
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'orders_{uuid.uuid4().hex[:8]}'
    dynamodb.create_table(
        TableName=name, BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'order_id', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'order_id', 'AttributeType': 'S'}],
        StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    try:
        for i in range(100):
            dynamodb.put_item(TableName=name, Item={
                'order_id': {'S': f'o-{i:03d}'}, 'status': {'S': 'placed'},
                'total': {'N': f'{i}.50'}})
        monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
        source = settings(dynamodb_url)
        catalog = discover(source, [name])
        for stream in catalog['streams']:
            stream['replication_method'] = 'LOG_BASED'
            stream['destination_table'] = 'orders'
            for item in stream['metadata']:
                item['metadata']['selected'] = True
        pipeline_name = f'log_based_{uuid.uuid4().hex[:8]}'
        pipeline = Pipeline.create(pipeline_name, pipeline_type=PipelineType.INTEGRATION,
                                   repo_path=mage_project)
        with open(pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=catalog), file)

        def block(kind, connector, config):
            created = Block.create(f'{pipeline_name}_{kind}', 'data_loader' if kind == 'source'
                                   else 'data_exporter', mage_project, language='yaml')
            with open(created.file_path, 'w') as file:
                file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                    '\n'.join(f'{k}: {json.dumps(v)}' for k, v in config.items()),
                    '  ') + '\n')
            return created

        loader = block('source', 'dynamodb', source)
        exporter = block('destination', 'postgresql',
                         connection_config(postgres_settings, schema, table='orders'))
        pipeline.add_block(loader)
        pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

        def rows():
            with pg.cursor() as cursor:
                cursor.execute(f'SELECT order_id, status, _mage_deleted_at IS NOT NULL '
                               f'FROM {schema}.orders ORDER BY order_id')
                found = {row[0]: row[1:] for row in cursor.fetchall()}
            pg.rollback()
            return found

        run_integration_pipeline(pipeline.uuid)
        first = rows()
        assert len(first) == 100 and first['o-007'] == ('placed', False)

        dynamodb.update_item(TableName=name, Key={'order_id': {'S': 'o-007'}},
                             UpdateExpression='SET #s = :s',
                             ExpressionAttributeNames={'#s': 'status'},
                             ExpressionAttributeValues={':s': {'S': 'shipped'}})
        dynamodb.delete_item(TableName=name, Key={'order_id': {'S': 'o-008'}})
        dynamodb.put_item(TableName=name, Item={
            'order_id': {'S': 'o-100'}, 'status': {'S': 'placed'}, 'total': {'N': '100.50'}})
        run = run_integration_pipeline(pipeline.uuid)
        logs = '\n'.join(str(block_run.logs) for block_run in run.block_runs
                         if '_source' in block_run.block_uuid)
        assert f'Reading the changes of {name} from its stream' in logs
        second = rows()
        assert second['o-007'] == ('shipped', False)
        assert second['o-008'] == ('placed', True)
        assert second['o-100'] == ('placed', False)
        assert len(second) == 101
    finally:
        dynamodb.delete_table(TableName=name)


def test_with_new_images_only_a_delete_is_its_key(dynamodb, dynamodb_url, streamed,
                                                  tmp_path):
    """The NEW_IMAGE view has no old item: a removed item comes as its key, the other
    attributes null, with _mage_deleted_at."""
    table = streamed('NEW_IMAGE')
    put(dynamodb, table, 1, 'one')
    config = settings(dynamodb_url)
    catalog = catalog_of(config, table, tmp_path)
    first = sync(config, catalog)
    put(dynamodb, table, 2, 'two')
    dynamodb.delete_item(TableName=table, Key={'id': {'N': '1'}})
    changes = records(sync(config, catalog, last_state(first)))
    deleted = [r for r in changes if r['_mage_deleted_at'] is not None]
    assert deleted == [{'id': 1, 'note': None, 'tags': None,
                        '_mage_deleted_at': deleted[0]['_mage_deleted_at']}]
    assert {'id': 2, 'note': 'two', 'tags': ['a', 'b'], '_mage_deleted_at': None} in changes
