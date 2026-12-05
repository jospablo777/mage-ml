"""
A data integration pipeline exported as a service (executor/integration.rs): PostgreSQL to
PostgreSQL, its password an env_var() reference the service fills in. The service copies
the stream on the engine, keeps its state, and a second run reads only the rows after the
bookmark and updates by key. With `singer_runtime: python` on the destination, the same run
writes with MageML's Python program; the run says which ran.
"""
import json
import textwrap
import uuid

import pytest

from integration_tests.exported_services import RUST_BUILD_TIMEOUT, RunningService
from integration_tests.postgres.test_integrations import discover, select, singer_binary


def build(project, postgres_settings, schema, tmp_path, destination_extra=''):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'copy_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION, repo_path=project)
    _, catalog = discover(postgres_settings, schema, tmp_path)
    path = select(catalog, tmp_path, stream='orders', replication_method='INCREMENTAL',
                  bookmark_properties=['updated_at'])
    catalog = json.loads(path.read_text())
    for stream in catalog['streams']:
        stream.update(destination_table='copied', unique_constraints=['id'],
                      unique_conflict_method='UPDATE')
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)

    def connection(target_schema):
        return textwrap.indent(textwrap.dedent(f'''\
            database: {postgres_settings['dbname']}
            host: {postgres_settings['host']}
            port: {postgres_settings['port']}
            username: {postgres_settings['user']}
            password: "{{{{ env_var('COPY_PASSWORD') }}}}"
            schema: {target_schema}
        '''), '  ')

    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write(f'source: postgresql\nconfig:\n{connection(schema)}')
    destination = Block.create(f'{name}_destination', 'data_exporter', project, language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write(f'destination: postgresql\nconfig:\n{connection(schema)}{destination_extra}')
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])
    return pipeline.uuid


def source_table(pg, schema, first, last):
    with pg.cursor() as cursor:
        cursor.execute(
            f'CREATE TABLE IF NOT EXISTS "{schema}".orders '
            '(id int PRIMARY KEY, item text, updated_at timestamptz NOT NULL)')
        cursor.execute(
            f'INSERT INTO "{schema}".orders SELECT g, \'item \' || g, '
            "timestamptz '2026-01-01' + g * interval '1 hour' "
            'FROM generate_series(%s, %s) g', (first, last))
    pg.commit()


def copied(pg, schema):
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT id), max(id) FROM "{schema}".copied')
        found = cursor.fetchone()
    pg.rollback()
    return found


def serve(mage_project, tmp_path, pipeline, postgres_settings):
    from mage_ai.pipeline_services import export

    captured = export.capture(mage_project, [pipeline], name='copy')
    directory = export.write(captured, str(tmp_path / 'service'), force=True)
    manifest = json.loads((directory / 'service.json').read_text())
    # The image: Python and mage-integrations only when a connector runs as its program.
    python = any(manifest['pipelines'][0]['integration'][role]['runtime'] == 'python'
                 for role in ('source', 'destination'))
    assert captured.needs_python == python
    # The connectors' programs are copied as MageML's own code is, with their packages.
    assert (directory / 'python/mage_integrations/destinations/postgresql/__init__.py'
            ).is_file() == python
    assert ('psycopg2-binary' in captured.requirements or 'psycopg2' in captured.requirements
            ) == python, captured.requirements
    service = RunningService(singer_binary(), directory, tmp_path / 'data',
                             COPY_PASSWORD=postgres_settings['password'])
    service.start()
    return service, manifest


def run(service, pipeline):
    import time

    deadline = time.time() + 120
    while True:
        try:
            return service.post(f'/v1/pipelines/{pipeline}/runs?wait=300', {}, timeout=320)
        except OSError:
            if time.time() > deadline:
                raise AssertionError(service.log.read_text()[-4000:])
            time.sleep(0.5)


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_an_integration_pipeline_runs_in_a_service_on_the_engine(
        mage_project, postgres_settings, pg, schema, tmp_path):
    source_table(pg, schema, 1, 100)
    pipeline = build(mage_project, postgres_settings, schema, tmp_path)
    service, manifest = serve(mage_project, tmp_path, pipeline, postgres_settings)
    try:
        [entry] = manifest['pipelines']
        integration = entry['integration']
        assert (integration['source']['runtime'], integration['destination']['runtime']) == (
            'engine', 'engine')
        # The secret stays a reference, listed for the service's environment.
        assert integration['source']['config']['password'] == {
            '$parts': [{'env': 'COPY_PASSWORD'}]}
        assert [v['name'] for v in manifest['environment']] == ['COPY_PASSWORD']

        first = run(service, pipeline)
        assert first['status'] == 'completed', (first, service.log.read_text()[-4000:])
        assert [(b['block'], b['status']) for b in first['blocks']] == [
            ('orders', 'completed')]
        assert copied(pg, schema) == (100, 100, 100)

        # From the bookmark: the bookmark's own row again (updated by key), and the new ones.
        source_table(pg, schema, 101, 120)
        second = run(service, pipeline)
        assert second['status'] == 'completed', second
        assert copied(pg, schema) == (120, 120, 120)
        log = service.log.read_text()
        assert 'Reading stream orders (INCREMENTAL) from postgresql on the engine.' in log
    finally:
        service.stop()


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_a_connector_can_run_as_its_python_program(mage_project, postgres_settings, pg,
                                                   schema, tmp_path):
    pytest.importorskip('psycopg2')
    source_table(pg, schema, 1, 30)
    pipeline = build(mage_project, postgres_settings, schema, tmp_path,
                     destination_extra='  singer_runtime: python\n')
    service, manifest = serve(mage_project, tmp_path, pipeline, postgres_settings)
    try:
        integration = manifest['pipelines'][0]['integration']
        assert (integration['source']['runtime'], integration['destination']['runtime']) == (
            'engine', 'python')
        result = run(service, pipeline)
        assert result['status'] == 'completed', (result, service.log.read_text()[-4000:])
        assert copied(pg, schema) == (30, 30, 30)
        assert 'Writing stream orders into postgresql on the Python program.' in \
            service.log.read_text()
    finally:
        service.stop()


def test_transformer_blocks_are_refused_by_name(mage_project, postgres_settings, schema,
                                               tmp_path):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.pipeline_services import export
    from mage_ai.pipeline_services.export import ExportError

    pipeline = build(mage_project, postgres_settings, schema, tmp_path)
    loaded = Pipeline.get(pipeline, repo_path=mage_project)
    transformer = Block.create(f'{pipeline}_shape', 'transformer', mage_project,
                               language='python')
    loaded.add_block(transformer, upstream_block_uuids=[loaded.data_loader.uuid])
    with pytest.raises(ExportError) as raised:
        export.capture(mage_project, [pipeline], name='copy')
    text = str(raised.value)
    assert f'transforms its records in {transformer.uuid}' in text
