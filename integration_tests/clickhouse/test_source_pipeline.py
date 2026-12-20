"""
The ClickHouse source's tutorial (docs/data-integrations/sources/clickhouse.mdx) as Mage runs
it: ClickHouse into PostgreSQL, INCREMENTAL on updated_at with rows replaced by id. A second
run after a change in ClickHouse reads only the changed rows and replaces their copies.
"""
import json
import subprocess
import textwrap
import uuid

from integration_tests.exported_services import stream_service_binary
from integration_tests.mage_runner import run_integration_pipeline


def source_config(clickhouse_settings, database):
    s = clickhouse_settings
    return dict(host=s['host'], port=str(s['port']), username=s['username'],
                password=s['password'], database=database)


def discover(config, tmp_path):
    path = tmp_path / 'source.json'
    path.write_text(json.dumps(config))
    result = subprocess.run(
        [str(stream_service_binary()), 'singer', 'source', 'clickhouse', '--config', str(path),
         '--discover'], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr[-3000:]
    lines = result.stdout.splitlines()
    catalog = json.loads('\n'.join(lines[next(i for i, line in enumerate(lines)
                                              if line == '{'):]))
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'orders']
    for stream in catalog['streams']:
        stream['replication_method'] = 'INCREMENTAL'
        stream['replication_key'] = 'updated_at'
        stream['bookmark_properties'] = ['updated_at']
        stream['unique_conflict_method'] = 'UPDATE'
        stream['unique_constraints'] = ['id']
        stream['destination_table'] = 'orders'
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
            if metadata['breadcrumb'] == []:
                metadata['metadata']['replication-method'] = 'INCREMENTAL'
                metadata['metadata']['replication-key'] = 'updated_at'
    return catalog


def build(project, config, postgres_settings, schema, tmp_path):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'clickhouse_source_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=discover(config, tmp_path)), file)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write('source: clickhouse\nconfig:\n' + ''.join(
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
              table: orders
        '''))
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])
    return pipeline.uuid


def rows(pg, schema):
    with pg.cursor() as cursor:
        # Compared as numbers: the destination's NUMERIC keeps 1.10 as 1.1, the same number.
        cursor.execute(f'SELECT id::text, amount::numeric(18, 2)::text, note, big::text '
                       f'FROM {schema}.orders ORDER BY id')
        found = cursor.fetchall()
    pg.rollback()
    return found


def test_clickhouse_into_postgresql_incrementally(
    mage_project, ch, clickhouse_settings, clickhouse_database, pg, postgres_settings, schema,
    tmp_path, monkeypatch,
):
    ch.command(
        'CREATE TABLE orders (id UInt64, amount Decimal(18, 2), note String, big UInt64, '
        "updated_at DateTime64(6, 'UTC')) ENGINE = MergeTree ORDER BY id"
    )
    ch.command(
        "INSERT INTO orders VALUES (1, 1.10, 'a', 18446744073709551615, "
        "'2026-12-20 10:00:00'), (2, 2.50, 'b', 5, '2026-12-20 11:00:00')"
    )
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))
    config = source_config(clickhouse_settings, clickhouse_database)
    pipeline = build(mage_project, config, postgres_settings, schema, tmp_path)

    run_integration_pipeline(pipeline)
    assert rows(pg, schema) == [
        ('1', '1.10', 'a', '18446744073709551615'), ('2', '2.50', 'b', '5'),
    ]

    # Row 2 changes and row 3 is new; only they come in the second run.
    ch.command("INSERT INTO orders VALUES (2, 9.99, 'B', 5, '2026-12-20 12:00:00'), "
               "(3, 3.00, 'c', 7, '2026-12-20 12:30:00')")
    ch.command('OPTIMIZE TABLE orders FINAL')
    run_integration_pipeline(pipeline)
    assert rows(pg, schema) == [
        ('1', '1.10', 'a', '18446744073709551615'), ('2', '9.99', 'B', '5'),
        ('3', '3.00', 'c', '7'),
    ]
