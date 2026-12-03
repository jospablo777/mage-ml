"""
docs/guides/sftp-files.mdx as a test: CSV exports on an SFTP server (the compose bastion)
loaded into PostgreSQL by a data integration pipeline Mage runs, both ends on the engine.
The first run loads every file; after a file is added, the second loads only it; a third
loads nothing.
"""
import datetime as dt
import json
import subprocess
import textwrap
import time
import uuid

from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
)


def orders(day):
    rows = ['id,customer,amount,ordered_at']
    for i in range(2000):
        at = dt.datetime(2026, 1, day, 8) + dt.timedelta(seconds=i)
        rows.append(f'{day * 100_000 + i},c{i % 50},{i % 1000}.25,{at}')
    return '\n'.join(rows) + '\n'


def test_the_tutorial_pipeline_loads_new_files(mage_project, sftp, postgres_settings, schema,
                                               pg, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    now = int(time.time())
    for day in (1, 2):
        sftp['put'](f'exports/orders_2026-01-0{day}.csv', orders(day), now - 100 + day)
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    source = dict(host=sftp['host'], port=sftp['port'], username=sftp['user'],
                  password=sftp['password'], start_date='2026-01-01T00:00:00Z',
                  tables=[dict(table_name='orders', search_prefix=f"{sftp['folder']}/exports",
                               search_pattern=r'orders_.*\.csv$', delimiter=',',
                               date_overrides=['ordered_at'])])
    found = subprocess.run([str(singer_binary()), 'singer', 'source', 'sftp', '--config_json',
                            json.dumps(source), '--discover'],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    [stream] = catalog['streams']
    stream['destination_table'] = 'orders'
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

    loader = block('source', 'sftp', source)
    exporter = block('destination', 'postgresql',
                     connection_config(postgres_settings, schema, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    def loaded():
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*), COUNT(DISTINCT id), '
                           f'COUNT(DISTINCT _sdc_source_file) FROM {schema}.orders')
            return cursor.fetchone()

    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (4000, 4000, 2)

    sftp['put']('exports/orders_2026-01-03.csv', orders(3), now)
    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (6000, 6000, 3)

    run_integration_pipeline(pipeline.uuid)
    assert loaded() == (6000, 6000, 3)
