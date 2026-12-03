"""
docs/guides/mongodb-log-based.mdx as a test: a LOG_BASED MongoDB stream copied into another
database by a data integration pipeline Mage runs, both ends on the engine. The first run
copies the collection; after documents are added, changed and deleted, the second run
copies only those changes.
"""
import datetime as dt
import json
import subprocess
import textwrap
import uuid

from integration_tests.mongodb.test_integrations import host_and_port, source_command
from integration_tests.postgres.test_integrations import singer_binary


def test_the_tutorial_pipeline_copies_the_changes(mage_project, mongodb_url, mongo,
                                                  monkeypatch):
    from bson import ObjectId

    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    start = dt.datetime(2026, 1, 1)
    mongo['orders'].insert_many([
        {'n': i, 'customer': f'c{i % 50}', 'amount': i / 4, 'at': start + dt.timedelta(minutes=i)}
        for i in range(1000)
    ])
    copy = mongo.client[f'{mongo.name}_copy']
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    host, port = host_and_port(mongodb_url)
    source = dict(host=host, port=port, database=mongo.name, direct_connection='true')
    found = subprocess.run([*source_command(), '--config_json', json.dumps(source),
                            '--discover'], capture_output=True, text=True, timeout=120,
                           check=True)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for stream in catalog['streams']:
        stream['replication_method'] = 'LOG_BASED'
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
        assert copy['orders'].count_documents({}) == 1000
        first = mongo['orders'].find_one({'n': 7})
        # Keyed by _id: the copy's ids are the source's ObjectIds.
        assert copy['orders'].find_one({'_id': first['_id']})['n'] == 7

        mongo['orders'].insert_one({'n': 1000, 'customer': 'new'})
        mongo['orders'].update_one({'n': 7}, {'$set': {'customer': 'changed'}})
        gone = mongo['orders'].find_one({'n': 8})['_id']
        mongo['orders'].delete_one({'_id': gone})
        run_integration_pipeline(pipeline.uuid)

        assert copy['orders'].count_documents({}) == 1001
        assert copy['orders'].find_one({'_id': first['_id']})['customer'] == 'changed'
        assert copy['orders'].find_one({'n': 1000})['customer'] == 'new'
        deleted = copy['orders'].find_one({'_id': ObjectId(gone)})
        assert isinstance(deleted['_mage_deleted_at'], dt.datetime)
        assert copy['orders'].count_documents({'_mage_deleted_at': {'$ne': None}}) == 1
    finally:
        mongo.client.drop_database(copy.name)
