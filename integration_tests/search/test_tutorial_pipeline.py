"""
docs/guides/elasticsearch-index.mdx as a test: a MongoDB collection indexed in Elasticsearch
by a data integration pipeline Mage runs (the source on Python, the destination on the
engine), one index per month, run twice. MAGE_TEST_PIPELINE_ROWS sets the orders (the
tutorial: 100,000 a minute apart; here they are spread over the same three months).
"""
import collections
import datetime as dt
import json
import os
import subprocess
import sys
import textwrap
import uuid

from integration_tests.mongodb.test_integrations import SOURCE, host_and_port
from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.search.test_singer_destination_parity import call

ROWS = int(os.getenv('MAGE_TEST_PIPELINE_ROWS', '5000'))


def test_the_tutorial_pipeline_indexes_the_collection(mage_project, mongodb_url, mongo,
                                                      elasticsearch_url, monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    start = dt.datetime(2026, 1, 1)
    step = dt.timedelta(minutes=100_000 / ROWS)
    orders = [{'n': i, 'customer': f'c{i % 5000}', 'amount': (i % 10000) / 100,
               'at': start + i * step} for i in range(ROWS)]
    mongo['orders'].insert_many(orders)
    months = collections.Counter(o['at'].strftime('%Y.%m') for o in orders)
    table = f'it_{uuid.uuid4().hex[:8]}'
    prefix = table.replace('_', '-')
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    host, port = host_and_port(mongodb_url)
    source = dict(host=host, port=port, database=mongo.name, direct_connection='true')
    found = subprocess.run([sys.executable, str(SOURCE), '--config_json', json.dumps(source),
                            '--discover'], capture_output=True, text=True, timeout=120,
                           check=True)
    catalog = json.loads(found.stdout)
    for stream in catalog['streams']:
        stream['replication_method'] = 'FULL_TABLE'
        # The destination's table: the index names' stream_name.
        stream['destination_table'] = table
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

    scheme, rest = elasticsearch_url.split('://')
    es_host, es_port = rest.rstrip('/').split(':')
    loader = block('source', 'mongodb', source)
    exporter = block('destination', 'elasticsearch', dict(
        scheme=scheme, host=es_host, port=int(es_port),
        # Raw: Mage renders a block's settings with Jinja before the destination does.
        index_format='{% raw %}{{ stream_name }}-{{ to_monthly(at) }}{% endraw %}',
        index_schema_fields={'orders': {'at': 'at'}},
        bulk_kwargs={'chunk_size': 2000},
    ))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    def indices():
        call(f'{elasticsearch_url}/{prefix}*/_refresh', 'POST')
        listed = call(f'{elasticsearch_url}/_cat/indices/{prefix}*?format=json') or []
        return {i['index'].replace(f'{prefix}-', ''): int(i['docs.count']) for i in listed}

    try:
        run_integration_pipeline(pipeline.uuid)
        assert indices() == dict(months)
        first = call(f'{elasticsearch_url}/{prefix}-2026.01/_search', 'POST',
                     {'size': 1, 'sort': [{'n': 'asc'}]})['hits']['hits'][0]
        assert first['_id'] == str(mongo['orders'].find_one({'n': 0})['_id'])
        assert first['_source']['at'] == '2026-01-01T00:00:00+00:00'
        # Again: the ids come from the orders, so the documents are replaced.
        run_integration_pipeline(pipeline.uuid)
        assert indices() == dict(months)
    finally:
        for index in call(f'{elasticsearch_url}/_cat/indices/{prefix}*?format=json') or []:
            call(f"{elasticsearch_url}/{index['index']}", 'DELETE')
