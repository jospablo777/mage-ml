"""
docs/guides/dynamodb-to-postgres.mdx as a test: a DynamoDB table of orders (DynamoDB
Local) copied into PostgreSQL by a data integration pipeline Mage runs, both ends on the
engine. The first run copies every item, nested maps as JSON; after an item changes and
items are added, the second run updates the changed row by its key and adds the new ones.
"""
import json
import subprocess
import textwrap
import uuid

from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
)


def order(i):
    return {'order_id': {'S': f'o-{i:05d}'}, 'customer': {'S': f'c{i % 50}'},
            'total': {'N': f'{i % 500}.75'}, 'status': {'S': 'placed'},
            'items': {'L': [{'M': {'sku': {'S': f's{i % 7}'}, 'quantity': {'N': '2'}}}]}}


def put(dynamodb, table, items):
    for start in range(0, len(items), 25):
        dynamodb.batch_write_item(RequestItems={
            table: [{'PutRequest': {'Item': item}} for item in items[start:start + 25]]})


def test_the_tutorial_pipeline_copies_the_table(mage_project, dynamodb, dynamodb_url,
                                                postgres_settings, schema, pg, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    table = dynamodb.make_table('orders', [('order_id', 'HASH')], [('order_id', 'S')])
    put(dynamodb, table, [order(i) for i in range(1000)])
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    source = dict(aws_region='us-west-2', aws_access_key_id='mage',
                  aws_secret_access_key='mage-secret', aws_endpoint=dynamodb_url)
    found = subprocess.run([str(singer_binary()), 'singer', 'source', 'dynamodb', '--config_json',
                            json.dumps(source), '--discover', '--selected_streams_json',
                            json.dumps([table])],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    [stream] = catalog['streams']
    stream['destination_table'] = 'orders'
    # Rows are updated by their key on the next runs.
    stream['unique_constraints'] = ['order_id']
    stream['unique_conflict_method'] = 'UPDATE'
    for metadata in stream['metadata']:
        metadata['metadata']['selected'] = True
    name = f'tutorial_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                               repo_path=mage_project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)

    def block(kind, connector, settings):
        created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                               else 'data_exporter', mage_project, language='yaml')
        with open(created.file_path, 'w') as file:
            file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ') + '\n')
        return created

    loader = block('source', 'dynamodb', source)
    exporter = block('destination', 'postgresql',
                     connection_config(postgres_settings, schema, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    def loaded():
        with pg.cursor() as cursor:
            cursor.execute(f"""
                SELECT COUNT(*), COUNT(DISTINCT order_id),
                       COUNT(*) FILTER (WHERE status = 'shipped'),
                       MAX(items[1] ->> 'sku')
                FROM {schema}.orders""")
            return cursor.fetchone()

    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (1000, 1000, 0, 's6')

    dynamodb.update_item(TableName=table, Key={'order_id': {'S': 'o-00007'}},
                         UpdateExpression='SET #s = :s', ExpressionAttributeNames={'#s': 'status'},
                         ExpressionAttributeValues={':s': {'S': 'shipped'}})
    put(dynamodb, table, [order(i) for i in range(1000, 1050)])
    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (1050, 1050, 1, 's6')
    with pg.cursor() as cursor:
        cursor.execute(f"SELECT total::text, customer, status FROM {schema}.orders "
                       "WHERE order_id = 'o-00007'")
        assert cursor.fetchone() == ('7.75', 'c7', 'shipped')
