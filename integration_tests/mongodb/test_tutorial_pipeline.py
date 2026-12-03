"""
docs/guides/mongodb-copy.mdx as a test: a MongoDB collection copied into another database by
a data integration pipeline Mage runs (the source on Python, the destination on the
engine), run twice with documents removed from the source between the runs.
MAGE_TEST_PIPELINE_ROWS sets the documents (the tutorial: 200,000).
"""
import datetime as dt
import json
import os
import subprocess
import sys
import textwrap
import uuid

from integration_tests.mongodb.test_integrations import SOURCE, host_and_port
from integration_tests.postgres.test_integrations import singer_binary

ROWS = int(os.getenv('MAGE_TEST_PIPELINE_ROWS', '5000'))


def summary(collection):
    """Documents, distinct _ids, the sum of amount, and the first and last date."""
    [found] = collection.aggregate([{'$group': {
        '_id': None, 'count': {'$sum': 1}, 'ids': {'$addToSet': '$_id'},
        'amount': {'$sum': '$amount'}, 'first': {'$min': '$at'}, 'last': {'$max': '$at'},
    }}], allowDiskUse=True)
    return (found['count'], len(found['ids']), round(found['amount'], 2), found['first'],
            found['last'])


def test_the_tutorial_pipeline_copies_the_collection(mage_project, mongodb_url, mongo,
                                                     monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    start = dt.datetime(2026, 1, 1)
    mongo['orders'].insert_many([
        {'n': i, 'customer': f'c{i % 5000}', 'amount': (i % 10000) / 100,
         'at': start + dt.timedelta(seconds=i), 'tags': ['a', str(i % 3)]}
        for i in range(ROWS)
    ])
    copy = mongo.client[f'{mongo.name}_copy']
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    host, port = host_and_port(mongodb_url)
    source = dict(host=host, port=port, database=mongo.name, direct_connection='true')
    found = subprocess.run([sys.executable, str(SOURCE), '--config_json', json.dumps(source),
                            '--discover'], capture_output=True, text=True, timeout=120,
                           check=True)
    catalog = json.loads(found.stdout)
    for stream in catalog['streams']:
        stream['replication_method'] = 'FULL_TABLE'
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
            file.write(f'{kind}: mongodb\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ') + '\n')
        return created

    loader = block('source', source)
    exporter = block('destination', dict(connection_string=mongodb_url,
                                         db_name=copy.name, table_name='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])
    try:
        run_integration_pipeline(pipeline.uuid)
        assert summary(copy['orders']) == summary(mongo['orders'])
        assert summary(mongo['orders'])[0] == ROWS
        first = copy['orders'].find_one({'n': 1})
        assert first['_id'] == str(mongo['orders'].find_one({'n': 1})['_id'])
        assert first['at'] == start + dt.timedelta(seconds=1)

        # Run again with a tenth of the documents gone from the source: the copy follows.
        mongo['orders'].delete_many({'n': {'$mod': [10, 0]}})
        run_integration_pipeline(pipeline.uuid)
        assert summary(copy['orders']) == summary(mongo['orders'])
        assert copy['orders'].count_documents({'n': {'$mod': [10, 0]}}) == 0
    finally:
        mongo.client.drop_database(copy.name)
