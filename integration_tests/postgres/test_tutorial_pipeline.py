"""
docs/guides/postgres-rust-destination.mdx as a test: a PostgreSQL table copied into another
schema by a data integration pipeline Mage runs, on the engine, checked against the source.
MAGE_TEST_PIPELINE_ROWS sets the rows (the tutorial: a million).
"""
import json
import os
import subprocess
import textwrap
import uuid

from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
    source,
)

ROWS = int(os.getenv('MAGE_TEST_PIPELINE_ROWS', '5000'))
CHECK = ('SELECT count(*), count(DISTINCT id), sum(amount)::numeric(14, 2)::text, '
         'min(ordered_at), max(ordered_at) FROM {table}')


def test_the_tutorial_pipeline_copies_the_table(
    mage_project, pg, schema, postgres_settings, tmp_path, monkeypatch,
):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    target = f'{schema}_copy'
    with pg.cursor() as cursor:
        cursor.execute(f"""
            CREATE SCHEMA {target};
            CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, customer text,
              amount numeric(12, 2), units integer, ordered_at timestamptz, paid boolean,
              note text);
            INSERT INTO {schema}.orders SELECT n, 'c' || (n % 5000), (n % 10000) / 100.0,
              n % 7, timestamptz '2026-01-01' + n * interval '1 second', n % 2 = 0,
              md5(n::text) FROM generate_series(1, {ROWS}) n;
        """)
    pg.commit()
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = connection_config(postgres_settings, schema)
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

    def block(kind, connector, settings):
        created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                               else 'data_exporter', mage_project, language='yaml')
        with open(created.file_path, 'w') as file:
            file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ') + '\n')
        return created

    loader = block('source', 'postgresql', config)
    exporter = block('destination', 'postgresql',
                     connection_config(postgres_settings, target, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    run_integration_pipeline(pipeline.uuid)

    with pg.cursor() as cursor:
        cursor.execute(CHECK.format(table=f'{schema}.orders'))
        want = cursor.fetchone()
        cursor.execute(CHECK.format(table=f'{target}.orders'))
        got = cursor.fetchone()
        cursor.execute(
            'SELECT column_name, data_type FROM information_schema.columns WHERE '
            "table_schema = %s AND table_name = 'orders' AND column_name IN "
            "('amount', 'ordered_at') ORDER BY 1", (target,))
        types = cursor.fetchall()
    pg.rollback()
    assert got == want
    assert want[0] == want[1] == ROWS
    # numeric(12, 2) in the source: an exact column in the copy too (L-206).
    assert types == [('amount', 'numeric'),
                     ('ordered_at', 'timestamp with time zone')]
