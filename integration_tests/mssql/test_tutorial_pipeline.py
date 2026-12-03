"""
docs/guides/sqlserver-to-postgres.mdx and docs/guides/postgres-to-sqlserver.mdx as tests,
on Babelfish for PostgreSQL (SQL Server's protocol): data integration pipelines Mage runs,
both ends on the engine.

SQL Server to PostgreSQL: an orders table copied, then only the rows changed since, by their
`updated_at`. PostgreSQL to SQL Server: a customers table copied, then changed rows updated
by their key.
"""
import json
import subprocess
import textwrap
import uuid

from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
    source,
)


def mssql_config(mssql_settings, schema, **extra):
    return dict(host=mssql_settings['host'], port=mssql_settings['port'],
                database=mssql_settings['database'], username=mssql_settings['user'],
                password=mssql_settings['password'], schema=schema, encrypt=False, **extra)


def pipeline_of(mage_project, source_name, source_settings, destination_name,
                destination_settings, catalog):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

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

    loader = block('source', source_name, source_settings)
    exporter = block('destination', destination_name, destination_settings)
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])
    return pipeline


def discover(command, config, table):
    found = subprocess.run([*map(str, command), '--config_json', json.dumps(config),
                            '--discover', '--selected_streams_json', json.dumps([table])],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for stream in catalog['streams']:
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    return catalog


def test_sql_server_orders_are_copied_then_kept_in_step(mage_project, mssql_settings,
                                                       mssql_schema, postgres_settings, pg,
                                                       schema, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline

    ms_schema, connection = mssql_schema
    with connection.cursor() as cursor:
        cursor.execute(f'''CREATE TABLE {ms_schema}.orders (
            id BIGINT PRIMARY KEY, customer NVARCHAR(50), amount DECIMAL(10, 2),
            status NVARCHAR(20), updated_at DATETIME2(6))''')
        cursor.execute(f'''
            WITH d AS (SELECT n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) v(n)),
            nums AS (SELECT a.n + 10 * b.n + 100 * c.n AS i FROM d a, d b, d c)
            INSERT INTO {ms_schema}.orders
            SELECT i + 1, CONCAT('c', i % 50), (i + 1) * 1.25, 'placed',
                   DATEADD(minute, i, '2026-01-01')
            FROM nums''')
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = mssql_config(mssql_settings, ms_schema)
    catalog = discover([singer_binary(), 'singer', 'source', 'mssql'], config, 'orders')
    for stream in catalog['streams']:
        stream.update(replication_method='INCREMENTAL', replication_key='updated_at',
                      bookmark_properties=['updated_at'], unique_constraints=['id'],
                      unique_conflict_method='UPDATE', destination_table='orders')
    pipeline = pipeline_of(mage_project, 'mssql', config, 'postgresql',
                           connection_config(postgres_settings, schema, table='orders'),
                           catalog)

    def loaded():
        with pg.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'shipped'), "
                           f'SUM(amount) FROM {schema}.orders')
            return cursor.fetchone()

    run_integration_pipeline(pipeline.uuid)
    assert loaded()[:2] == (1000, 0)
    with connection.cursor() as cursor:
        cursor.execute(f"UPDATE {ms_schema}.orders SET status = 'shipped', "
                       "updated_at = '2026-02-01' WHERE id IN (1, 2)")
    run_integration_pipeline(pipeline.uuid)
    assert loaded()[:2] == (1000, 2)


def test_postgres_customers_are_upserted_into_sql_server(mage_project, mssql_settings,
                                                         mssql_schema, postgres_settings, pg,
                                                         schema, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline

    ms_schema, connection = mssql_schema
    with pg.cursor() as cursor:
        cursor.execute(f'''
            CREATE TABLE {schema}.customers (id bigint PRIMARY KEY, name text, city text,
              joined_at timestamptz, vip boolean);
            INSERT INTO {schema}.customers SELECT i, 'customer ' || i, 'Zürich',
              '2026-01-01'::timestamptz + i * interval '1 hour', i % 10 = 0
            FROM generate_series(1, 3000) i''')
    pg.commit()
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = connection_config(postgres_settings, schema)
    catalog = discover(source(), config, 'customers')
    for stream in catalog['streams']:
        stream.update(replication_method='FULL_TABLE', unique_constraints=['id'],
                      unique_conflict_method='UPDATE', destination_table='customers')
    pipeline = pipeline_of(mage_project, 'postgresql', config, 'mssql',
                           mssql_config(mssql_settings, ms_schema, table='customers'), catalog)

    def loaded():
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*), SUM(CAST(vip AS INT)), MIN(city) '
                           f'FROM {ms_schema}.customers')
            return tuple(cursor.fetchone())

    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (3000, 300, 'Zürich')
    with pg.cursor() as cursor:
        cursor.execute(f"UPDATE {schema}.customers SET city = 'Bern' WHERE id <= 10")
    pg.commit()
    run_integration_pipeline(pipeline.uuid)
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM {ms_schema}.customers WHERE city = 'Bern'")
        assert cursor.fetchone()[0] == 10
    assert loaded()[0] == 3000
