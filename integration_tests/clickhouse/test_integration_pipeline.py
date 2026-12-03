"""
A MySQL to ClickHouse data integration pipeline run by Mage as its scheduler runs it, on
the engine, as the ClickHouse load tutorial (docs/guides/clickhouse-rust-destination.mdx)
builds it: the table's columns, keys and rows against the source, the record metadata,
and a second run that appends. MAGE_TEST_PIPELINE_ROWS sets the rows (the tutorial: a
million).
"""
import json
import os
import subprocess
import textwrap
import uuid

from integration_tests.exported_services import stream_service_binary
from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.mysql.test_integrations import connection_config

ROWS = int(os.getenv('MAGE_TEST_PIPELINE_ROWS', '5000'))


def discover(mysql_settings, database, tmp_path):
    """The engine's catalog of the source, with `orders` selected and keyed by id."""
    config = tmp_path / 'source.json'
    config.write_text(json.dumps(connection_config(mysql_settings, database)))
    result = subprocess.run(
        [str(stream_service_binary()), 'singer', 'source', 'mysql', '--config', str(config),
         '--discover'], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr[-3000:]
    lines = result.stdout.splitlines()
    catalog = json.loads('\n'.join(lines[next(i for i, line in enumerate(lines)
                                              if line == '{'):]))
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'orders']
    for stream in catalog['streams']:
        stream['replication_method'] = 'FULL_TABLE'
        stream['key_properties'] = ['id']
        stream['destination_table'] = 'orders'
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    return catalog


def build(project, mysql_settings, database, clickhouse_url, tmp_path):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'clickhouse_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=discover(mysql_settings, database, tmp_path)), file)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write(textwrap.dedent(f'''\
            source: mysql
            config:
              database: {database}
              host: {mysql_settings['host']}
              port: {mysql_settings['port']}
              username: {mysql_settings['user']}
              password: {mysql_settings['password']}
        '''))
    destination = Block.create(f'{name}_destination', 'data_exporter', project, language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write(textwrap.dedent(f'''\
            destination: clickhouse
            config:
              sqlalchemy_url: "{clickhouse_url}"
              table_name: orders
              add_record_metadata: true
        '''))
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])
    return pipeline.uuid


def test_the_tutorial_pipeline_loads_the_table(
    mage_project, my, mysql_settings, mysql_database, ch, clickhouse_settings,
    clickhouse_database, tmp_path, monkeypatch,
):
    with my.cursor() as cursor:
        cursor.execute('''
            CREATE TABLE orders (id bigint PRIMARY KEY, customer varchar(20),
              amount decimal(12, 2), ordered_at datetime(6), note varchar(64))''')
        cursor.execute('SET SESSION cte_max_recursion_depth = 2000000')
        cursor.execute(f'''
            INSERT INTO orders WITH RECURSIVE n (i) AS (
              SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS})
            SELECT i, CONCAT('c', i % 5000), (i % 10000) / 100.0,
              TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i SECOND, MD5(i) FROM n''')
        cursor.execute(
            "SELECT count(*), sum(amount), DATE_FORMAT(min(ordered_at), '%Y-%m-%d %T.%f'), "
            "DATE_FORMAT(max(ordered_at), '%Y-%m-%d %T.%f') FROM orders")
        count, total, first, last = cursor.fetchone()
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))
    s = clickhouse_settings
    url = (f"clickhouse+http://{s['username']}:{s['password']}@{s['host']}:{s['port']}/"
           f'{clickhouse_database}')
    pipeline = build(mage_project, mysql_settings, mysql_database, url, tmp_path)

    run_integration_pipeline(pipeline)

    rows, ids, amount, low, high, received = ch.query(
        'SELECT count(), uniqExact(id), sum(amount), toString(min(ordered_at)), '
        'toString(max(ordered_at)), countIf(_sdc_received_at IS NULL) FROM orders',
    ).result_rows[0]
    assert (rows, ids, received) == (count, count, 0) == (ROWS, ROWS, 0)
    assert round(amount, 2) == float(total)
    assert (low, high) == (first, last)
    columns = dict(ch.query(
        'SELECT name, type FROM system.columns WHERE database = currentDatabase() '
        "AND table = 'orders' ORDER BY position").result_rows)
    # The source lists the columns as the table has them (I-741).
    assert list(columns)[:5] == ['id', 'customer', 'amount', 'ordered_at', 'note']
    assert columns['id'] == 'Int64'
    assert columns['amount'] == 'Nullable(Float64)'
    assert columns['ordered_at'] == "Nullable(DateTime64(6, 'UTC'))"
    assert list(columns)[5:] == [
        '_sdc_extracted_at', '_sdc_received_at', '_sdc_batched_at', '_sdc_deleted_at',
        '_sdc_sequence', '_sdc_table_version']
    assert ch.query("SELECT sorting_key FROM system.tables WHERE database = "
                    "currentDatabase() AND name = 'orders'").result_rows == [('id',)]

    run_integration_pipeline(pipeline)

    assert ch.query('SELECT count() FROM orders').result_rows == [(2 * ROWS,)]
