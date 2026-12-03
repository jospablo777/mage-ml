"""
docs/guides/s3-files-incremental.mdx as a test: CSV files in a MinIO bucket loaded into
PostgreSQL by a data integration pipeline Mage runs, both ends on the engine. The first run
loads every file; after a file is added, the second loads only it; a third loads nothing.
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
    for i in range(5000):
        at = dt.datetime(2026, 1, day, 8) + dt.timedelta(seconds=i)
        rows.append(f'{day * 100_000 + i},c{i % 50},{i % 1000}.25,{at}')
    return ('\n'.join(rows) + '\n').encode()


def test_the_tutorial_pipeline_loads_new_files(mage_project, connector_config, s3, bucket,
                                               postgres_settings, schema, pg, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    for day in (1, 2):
        s3.put_object(Bucket=bucket, Key=f'orders/2026-01-0{day}.csv', Body=orders(day))
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    source = dict(connector_config, prefix='orders/')
    found = subprocess.run([str(singer_binary()), 'singer', 'source', 'amazon_s3',
                            '--config_json', json.dumps(source), '--discover'],
                           capture_output=True, text=True, timeout=120, check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    [stream] = catalog['streams']
    assert {k: v['type'] for k, v in stream['schema']['properties'].items()} == {
        'id': ['null', 'integer'], 'customer': ['null', 'string'],
        'amount': ['null', 'number'], 'ordered_at': ['null', 'string'],
        '_s3_last_modified': ['string']}
    stream['replication_method'] = 'INCREMENTAL'
    stream['replication_key'] = '_s3_last_modified'
    stream['bookmark_properties'] = ['_s3_last_modified']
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

    loader = block('source', 'amazon_s3', source)
    exporter = block('destination', 'postgresql',
                     connection_config(postgres_settings, schema, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    def loaded():
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*), COUNT(DISTINCT id), SUM(amount), '
                           f'COUNT(DISTINCT _s3_last_modified) FROM {schema}.orders')
            return cursor.fetchone()

    run_integration_pipeline(pipeline.uuid)
    assert loaded()[:2] == (10_000, 10_000)

    time.sleep(1.1)
    s3.put_object(Bucket=bucket, Key='orders/2026-01-03.csv', Body=orders(3))
    run_integration_pipeline(pipeline.uuid)
    count, ids, amount, files = loaded()
    assert (count, ids, files) == (15_000, 15_000, 3)
    assert float(amount) == 3 * sum(i % 1000 + 0.25 for i in range(5000))

    run_integration_pipeline(pipeline.uuid)
    assert loaded()[:2] == (15_000, 15_000)
