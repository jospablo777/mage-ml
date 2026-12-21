"""
MySQL into PostgreSQL as Mage runs it, with unsigned integers. A `bigint unsigned` holds up to
18446744073709551615, past PostgreSQL's BIGINT, which the destination created for every
integer: the sync failed on "value out of range for type bigint". Discovery now gives such a
column its maximum, and the destination creates NUMERIC(20,0) for it. Smaller unsigned columns
fit a BIGINT and keep it.
"""
import json
import textwrap
import uuid

from integration_tests.exported_services import stream_service_binary
from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.mysql.test_integrations import connection_config, discover


def catalog(mysql_settings, database, tmp_path):
    _, found = discover(mysql_settings, database, tmp_path)
    found['streams'] = [s for s in found['streams'] if s['tap_stream_id'] == 'counters']
    for stream in found['streams']:
        stream['replication_method'] = 'FULL_TABLE'
        stream['destination_table'] = 'counters'
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    return found


def build(project, config, found, postgres_settings, schema):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'mysql_unsigned_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=found), file)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write('source: mysql\nconfig:\n' + ''.join(
            f'  {key}: "{value}"\n' for key, value in config.items()))
    destination = Block.create(f'{name}_destination', 'data_exporter', project,
                               language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write(textwrap.dedent(f'''\
            destination: postgresql
            config:
              database: {postgres_settings['dbname']}
              host: {postgres_settings['host']}
              port: {postgres_settings['port']}
              username: {postgres_settings['user']}
              password: {postgres_settings['password']}
              schema: {schema}
              table: counters
        '''))
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])
    return pipeline.uuid


def test_bigint_unsigned_keeps_every_value_in_postgresql(
    mage_project, my, mysql_settings, mysql_database, pg, postgres_settings, schema, tmp_path,
    monkeypatch,
):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE counters (id int PRIMARY KEY, big bigint unsigned, '
                       'small int unsigned, signed_big bigint)')
        cursor.execute('INSERT INTO counters VALUES '
                       '(1, 18446744073709551615, 4294967295, -9223372036854775808), '
                       '(2, 5, 0, 9223372036854775807)')
    found = catalog(mysql_settings, mysql_database, tmp_path)
    properties = found['streams'][0]['schema']['properties']
    assert properties['big']['maximum'] == 18446744073709551615
    assert 'maximum' not in properties['small']
    assert 'maximum' not in properties['signed_big']

    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))
    config = connection_config(mysql_settings, mysql_database)
    run_integration_pipeline(build(mage_project, config, found, postgres_settings, schema))

    with pg.cursor() as cursor:
        cursor.execute('SELECT column_name, data_type, numeric_precision, numeric_scale '
                       'FROM information_schema.columns WHERE table_schema = %s '
                       "AND table_name = 'counters' AND column_name IN "
                       "('big', 'small', 'signed_big') ORDER BY column_name",
                       (schema,))
        types = cursor.fetchall()
        cursor.execute(f'SELECT id, big::text, small, signed_big FROM {schema}.counters '
                       'ORDER BY id')
        found_rows = cursor.fetchall()
    pg.rollback()
    assert types == [
        ('big', 'numeric', 20, 0), ('signed_big', 'bigint', 64, 0), ('small', 'bigint', 64, 0),
    ]
    assert found_rows == [
        (1, '18446744073709551615', 4294967295, -9223372036854775808),
        (2, '5', 0, 9223372036854775807),
    ]
