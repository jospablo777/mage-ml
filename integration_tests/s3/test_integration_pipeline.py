"""
A PostgreSQL to Amazon S3 (Parquet) data integration pipeline run by Mage as its scheduler
runs it, on the engine: it writes the file MageML's Python destination wrote for the same
source table (recorded in singer_expected/amazon_s3.json while it existed).
"""
import json
import textwrap
import uuid

from integration_tests.exported_services import stream_service_binary
from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.postgres.test_integrations import discover, select
from integration_tests.s3.test_singer_destination_parity import (  # noqa: F401 (fixture)
    objects,
    parquet_contents,
    place,
)
from integration_tests.singer_expected import compact, expected


def build(project, postgres_settings, schema, tmp_path, place, table):  # noqa: F811
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f's3_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    _, catalog = discover(postgres_settings, schema, tmp_path)
    with open(select(catalog, tmp_path)) as file:
        catalog = json.load(file)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write(textwrap.dedent(f'''\
            source: postgresql
            config:
              database: {postgres_settings['dbname']}
              host: {postgres_settings['host']}
              port: {postgres_settings['port']}
              username: {postgres_settings['user']}
              password: {postgres_settings['password']}
              schema: {schema}
        '''))
    destination = Block.create(f'{name}_destination', 'data_exporter', project, language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write('destination: amazon_s3\nconfig:\n' + textwrap.indent(json.dumps(dict(
            place, object_key_path=f'exports/{table}', file_type='parquet'), indent=2), '  '))
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])
    return pipeline.uuid


def test_the_engine_writes_the_files_the_python_destination_writes(
    mage_project, pg, postgres_settings, schema, tmp_path, place, s3, monkeypatch,  # noqa: F811
):
    from mage_ai.data_integrations import singer_runtime

    with pg.cursor() as cursor:
        cursor.execute(f'''
            CREATE TABLE {schema}.src (id bigint PRIMARY KEY, customer text,
              amount double precision, units integer, ordered_at timestamptz, paid boolean,
              note text, extra jsonb);
            INSERT INTO {schema}.src SELECT n, 'c' || (n % 50), (n % 1000) / 100.0, n % 7,
              timestamptz '2026-01-01' + n * interval '1 second', n % 2 = 0, md5(n::text),
              jsonb_build_object('n', n, 'tags', jsonb_build_array('a', n % 3))
              FROM generate_series(1, 5000) n;
            UPDATE {schema}.src SET customer = NULL, amount = NULL WHERE id % 11 = 0;
        ''')
    pg.commit()
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))

    def synced(runtime):
        singer_runtime._engine.cache_clear()
        pipeline = build(mage_project, postgres_settings, schema, tmp_path, place, runtime)
        run_integration_pipeline(pipeline)
        files = objects(s3, place['bucket'], f'exports/{runtime}/')
        assert len(files) == 1
        columns, rows, pandas = parquet_contents(files[0][1])
        return json.loads(json.dumps(dict(columns=columns, rows=compact(rows),
                                          count=len(rows), pandas=pandas), default=str))

    def by_name(found):
        """The columns in name order: a discovered catalog lists them in an order that
        varies from run to run, and the file follows it."""
        found = json.loads(json.dumps(found))
        found['columns'] = sorted(found['columns'])
        found['pandas']['columns'] = sorted(found['pandas']['columns'],
                                            key=lambda c: c['name'])
        return found

    want = by_name(expected('amazon_s3', 'pipeline_from_postgres', lambda: synced('python'),
                            same=lambda a, b: by_name(a) == by_name(b)))
    assert want['count'] == 5000
    assert 'pyarrow.Field<ordered_at: timestamp[us, tz=UTC]>' in want['columns']
    assert by_name(synced('rust')) == want
