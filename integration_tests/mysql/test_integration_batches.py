"""
The batches of one run of an INCREMENTAL stream (MySQL to MySQL, run by Mage, three rows a
batch) read each row once while the table changes: a row updated after its batch was read
moved the row at the next boundary out of every batch when batches read at an OFFSET (L-208).
"""
import json
import subprocess
import textwrap
import uuid

from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.mysql.test_integrations import (
    connection_config,
    singer_binary,
    source,
)


def build(project, mysql_settings, database, target, monkeypatch):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = connection_config(mysql_settings, database)
    found = subprocess.run([*map(str, source()), '--config_json', json.dumps(config),
                            '--discover', '--selected_streams_json', '["src"]'],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout)
    for stream in catalog['streams']:
        stream.update(replication_method='INCREMENTAL', bookmark_properties=['updated_at'],
                      destination_table='dst')
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    name = f'batches_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)

    def block(kind, settings):
        created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                               else 'data_exporter', project, language='yaml')
        with open(created.file_path, 'w') as file:
            file.write(f'{kind}: mysql\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ') + '\n')
        return created

    loader = block('source', dict(config, batch_fetch_limit=3))
    exporter = block('destination', connection_config(mysql_settings, target, table='dst'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])
    return pipeline.uuid


def test_a_row_updated_between_batches_moves_no_other_row_out(
    mage_project, my, mysql_settings, mysql_database, monkeypatch,
):
    target = f'{mysql_database}_copy'
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE src (id int PRIMARY KEY, name varchar(20), '
                       'updated_at datetime(6))')
        cursor.executemany('INSERT INTO src VALUES (%s, %s, %s)', [
            (n, f'row {n}', f'2024-01-01 {n:02d}:00:00') for n in range(1, 10)])
        cursor.execute(f'CREATE DATABASE `{target}`')
        cursor.execute(f'CREATE TABLE `{target}`.dst (id int PRIMARY KEY, name varchar(20), '
                       'updated_at datetime(6))')
        cursor.execute(f'CREATE TABLE `{target}`.moved (done int)')
        # When the first batch's rows arrive, row 2 moves to the end of the order, once.
        cursor.execute(f"""
            CREATE TRIGGER `{target}`.move_row AFTER INSERT ON `{target}`.dst FOR EACH ROW
            BEGIN
              IF (SELECT COUNT(*) FROM `{target}`.moved) = 0 THEN
                INSERT INTO `{target}`.moved VALUES (1);
                UPDATE `{mysql_database}`.src SET updated_at = '2030-01-01' WHERE id = 2;
              END IF;
            END""")
    try:
        pipeline = build(mage_project, mysql_settings, mysql_database, target, monkeypatch)

        run_integration_pipeline(pipeline)

        with my.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*) FROM `{target}`.moved')
            assert cursor.fetchone()[0] == 1
            cursor.execute(f'SELECT id FROM `{target}`.dst ORDER BY id')
            assert [row[0] for row in cursor.fetchall()] == list(range(1, 10))
    finally:
        with my.cursor() as cursor:
            cursor.execute(f'DROP DATABASE IF EXISTS `{target}`')
