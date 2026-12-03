"""
docs/guides/postgres-to-trino.mdx as a test: a PostgreSQL table copied into Trino's memory
catalog by a data integration pipeline Mage runs, both ends on the engine.
"""
import json
import subprocess
import textwrap
import uuid

import pytest

from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
    source,
)


@pytest.mark.parametrize('trino_catalog', ['memory'], indirect=True)
def test_the_tutorial_pipeline_loads_trino(mage_project, pg, schema, postgres_settings,
                                           trino_settings, trino_catalog, trino_schema, tr,
                                           monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    with pg.cursor() as cursor:
        cursor.execute(f'''
            CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, customer text,
              amount numeric(10, 2), paid boolean, ordered_at timestamptz);
            INSERT INTO {schema}.orders SELECT i, 'c' || i % 50, i * 1.25, i % 3 <> 0,
              '2026-01-01'::timestamptz + i * interval '1 minute'
            FROM generate_series(1, 5000) i''')
    pg.commit()
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = connection_config(postgres_settings, schema)
    found = subprocess.run([*map(str, source()), '--config_json', json.dumps(config),
                            '--discover', '--selected_streams_json', '["orders"]'],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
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

    def block(kind, connector, settings):
        created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                               else 'data_exporter', mage_project, language='yaml')
        with open(created.file_path, 'w') as file:
            file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ') + '\n')
        return created

    loader = block('source', 'postgresql', config)
    exporter = block('destination', 'trino', dict(
        host=trino_settings['host'], port=trino_settings['port'], username='mage',
        catalog='memory', connector='memory', schema=trino_schema, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    run_integration_pipeline(pipeline.uuid)

    assert tr('SELECT count(*), sum(amount), count_if(paid) FROM orders') == [
        [5000, 15628125.0, 3334]]
    types = {row[0]: row[1] for row in tr('DESCRIBE orders')}
    assert {k: types[k] for k in ('id', 'customer', 'amount', 'paid', 'ordered_at')} == {
        'id': 'bigint', 'customer': 'varchar', 'amount': 'double', 'paid': 'boolean',
        'ordered_at': 'varchar'}
