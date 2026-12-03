"""
docs/guides/mysql-rust-sync.mdx as a test: a MySQL table copied into another database by a
data integration pipeline Mage runs, on the engine, checked against the source.
MAGE_TEST_PIPELINE_ROWS sets the rows (the tutorial: a million).
"""
import json
import os
import subprocess
import textwrap
import uuid

from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.mysql.test_integrations import (
    connection_config,
    singer_binary,
    source,
)

ROWS = int(os.getenv('MAGE_TEST_PIPELINE_ROWS', '5000'))
CHECK = ("SELECT COUNT(*), COUNT(DISTINCT id), CAST(SUM(amount) AS DECIMAL(14, 2)), "
         "MIN(ordered_at), MAX(ordered_at) FROM {table}")


def test_the_tutorial_pipeline_copies_the_table(
    mage_project, my, mysql_settings, mysql_database, tmp_path, monkeypatch,
):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    target = f'{mysql_database}_copy'
    with my.cursor() as cursor:
        cursor.execute(f'CREATE DATABASE `{target}`')
        cursor.execute('CREATE TABLE orders (id bigint PRIMARY KEY, customer varchar(20), '
                       'amount decimal(12, 2), units int, ordered_at datetime(6), '
                       'paid tinyint(1), note varchar(64))')
        cursor.execute('SET SESSION cte_max_recursion_depth = 2000000')
        cursor.execute(
            'INSERT INTO orders WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 '
            f"FROM n WHERE i < {ROWS}) SELECT i, CONCAT('c', i % 5000), (i % 10000) / 100.0, "
            "i % 7, TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i SECOND, i % 2, MD5(i) FROM n")
    try:
        monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
        config = connection_config(mysql_settings, mysql_database)
        found = subprocess.run([*map(str, source()), '--config_json', json.dumps(config),
                                '--discover', '--selected_streams_json', '["orders"]'],
                               capture_output=True, text=True, timeout=120, check=True)
        catalog = json.loads(found.stdout)
        for stream in catalog['streams']:
            stream['replication_method'] = 'FULL_TABLE'
            stream['destination_table'] = 'orders'
            for metadata in stream['metadata']:
                metadata['metadata']['selected'] = True
        name = f'tutorial_{uuid.uuid4().hex[:8]}'
        pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                                   repo_path=mage_project)
        with open(pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=catalog), file)

        def block(kind, settings):
            created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                                   else 'data_exporter', mage_project, language='yaml')
            with open(created.file_path, 'w') as file:
                file.write(f'{kind}: mysql\nconfig:\n' + textwrap.indent(
                    '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ')
                    + '\n')
            return created

        loader = block('source', config)
        exporter = block('destination', connection_config(mysql_settings, target,
                                                         table='orders'))
        pipeline.add_block(loader)
        pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

        run_integration_pipeline(pipeline.uuid)

        with my.cursor() as cursor:
            cursor.execute(CHECK.format(table=f'`{mysql_database}`.orders'))
            want = cursor.fetchone()
            cursor.execute(CHECK.format(table=f'`{target}`.orders'))
            got = cursor.fetchone()
            cursor.execute(
                'SELECT column_name, column_type FROM information_schema.columns WHERE '
                "table_schema = %s AND table_name = 'orders' AND column_name IN "
                "('amount', 'ordered_at') ORDER BY 1", (target,))
            types = cursor.fetchall()
        assert got == want
        assert want[0] == want[1] == ROWS
        assert types == [('amount', 'double'), ('ordered_at', 'datetime(6)')]
    finally:
        with my.cursor() as cursor:
            cursor.execute(f'DROP DATABASE IF EXISTS `{target}`')
