"""
Data integration pipelines in services (executor/integration.rs): the source and the
destination with their secrets as references, the engine where it has the connector (its
cargo feature in the image), the Python program on request or where the engine has none,
the selected streams, and what is refused.
"""
import json
import textwrap
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.constants import PipelineType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.pipeline_services import export
from mage_ai.pipeline_services.export import ExportError
from mage_ai.tests.pipeline_services.test_export import ExportTestCase

MYSQL = '''
    source: mysql
    config:
      host: db
      database: shop
      username: reader
      password: "{{ env_var('SHOP_PASSWORD') }}"
'''
CLICKHOUSE = '''
    destination: clickhouse
    config:
      connection_url: "{{ env_var('CLICKHOUSE_URL') }}"
      database: warehouse
'''


def stream(tap_stream_id, selected=True, **extra):
    return dict(tap_stream_id=tap_stream_id, stream=tap_stream_id, schema=dict(properties={}),
                metadata=[dict(breadcrumb=[], metadata=dict(selected=selected))], **extra)


class IntegrationExportTest(ExportTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(
            f'{self._testMethodName}_copy', pipeline_type=PipelineType.INTEGRATION,
            repo_path=self.repo_path,
        )
        self.addCleanup(self.pipeline.delete)

    def build(self, source=MYSQL, destination=CLICKHOUSE, streams=None):
        streams = streams if streams is not None else [
            stream('shop-orders', destination_table='orders', replication_method='FULL_TABLE'),
            stream('shop-notes', selected=False),
        ]
        with open(self.pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=dict(streams=streams)), file)
        blocks = []
        for name, kind, code in (('source', 'data_loader', source),
                                 ('destination', 'data_exporter', destination)):
            block = Block.create(f'{self.pipeline.uuid}_{name}', kind, self.repo_path,
                                 language='yaml')
            Path(block.file_path).write_text(textwrap.dedent(code))
            self.pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in blocks])
            blocks.append(block)

    def capture(self):
        return export.capture(self.repo_path, [self.pipeline.uuid])

    def test_connectors_on_the_engine_with_their_features_and_secrets_as_references(self):
        self.build()
        captured = self.capture()
        [entry] = captured.manifest['pipelines']
        self.assertEqual((entry['blocks'], entry['max_concurrent_runs']), ([], 1))
        integration = entry['integration']
        self.assertEqual(integration['source'], dict(name='mysql', runtime='engine', config=dict(
            host='db', database='shop', username='reader',
            password={'$parts': [{'env': 'SHOP_PASSWORD'}]})))
        self.assertEqual(integration['destination']['runtime'], 'engine')
        # The stream whose selection is off is left out.
        self.assertEqual([s['tap_stream_id'] for s in integration['streams']], ['shop-orders'])
        self.assertEqual(integration['streams'][0]['destination_table'], 'orders')
        self.assertIn('mysql', captured.engine_features)
        self.assertIn('clickhouse', captured.engine_features)
        self.assertFalse(captured.needs_python)
        self.assertIn('copy: data integration, mysql (engine) to clickhouse (engine), '
                      '1 stream(s): shop-orders', export.report(captured))
        variables = {v['name']: v for v in captured.manifest['environment']}
        self.assertEqual(set(variables), {'SHOP_PASSWORD', 'CLICKHOUSE_URL'})
        self.assertTrue(variables['SHOP_PASSWORD']['secret'])

    def test_a_connector_the_engine_lacks_or_asked_for_runs_as_its_python_program(self):
        self.build(destination='''
            destination: snowflake
            config:
              account: acme
              password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
        ''', source=MYSQL.replace('username: reader', 'username: reader\n      '
                                  'singer_runtime: python'))
        captured = self.capture()
        integration = captured.manifest['pipelines'][0]['integration']
        self.assertEqual(
            (integration['source']['runtime'], integration['destination']['runtime']),
            ('python', 'python'))
        # The setting chose the runtime; it is not the connector's.
        self.assertNotIn('singer_runtime', integration['source']['config'])
        self.assertTrue(captured.needs_python)
        self.assertNotIn('mysql', captured.engine_features)
        self.assertTrue(any('snowflake runs as its Python program (the engine has no such '
                            'connector)' in n for n in captured.notes), captured.notes)

    def test_what_a_service_cannot_run_is_refused_by_name(self):
        self.build(source='''
            source: mysql
            config:
              host: db
              password: written-here
              singer_runtime: engine
        ''', destination='''
            destination: snowflake
            config:
              account: acme
              singer_runtime: engine
        ''', streams=[stream('a', selected=False)])
        with self.assertRaises(ExportError) as raised:
            self.capture()
        text = '\n'.join(raised.exception.problems)
        self.assertIn('password is written in the file', text)
        self.assertIn('the engine has no snowflake destination', text)
        self.assertIn('has no selected stream', text)

    def test_a_local_run_takes_a_password_written_in_the_file(self):
        self.build(source=MYSQL.replace("\"{{ env_var('SHOP_PASSWORD') }}\"", 'written-here'))
        captured = export.capture(self.repo_path, [self.pipeline.uuid], local=True)
        password = captured.manifest['pipelines'][0]['integration']['source']['config'][
            'password']
        [(name, value)] = captured.local_env.items()
        self.assertEqual(password, {'$parts': [{'env': name}]})
        self.assertEqual(value, 'written-here')

    def transformed(self, configuration=None):
        """The pipeline's source, a Python transformer, then its destination."""
        with open(self.pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=dict(streams=[stream('shop-orders')])), file)
        blocks = []
        for name, kind, language, code in (
            ('source', 'data_loader', 'yaml', MYSQL),
            ('clean', 'transformer', 'python', """
                @transformer
                def clean(df, *args, **kwargs):
                    return df[df['amount'] > 0]
            """),
            ('destination', 'data_exporter', 'yaml', CLICKHOUSE),
        ):
            block = Block.create(f'{self.pipeline.uuid}_{name}', kind, self.repo_path,
                                 language=language)
            Path(block.file_path).write_text(textwrap.dedent(code))
            self.pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in blocks[-1:]])
            blocks.append(block)
        if configuration:
            # A block's configuration lives in its pipeline's file.
            self.pipeline.blocks_by_uuid[blocks[1].uuid].configuration = configuration
            self.pipeline.save()
        return blocks[1]

    def test_a_python_transformer_runs_between_the_source_and_the_destination(self):
        transformer = self.transformed(configuration=dict(records_per_call=500))
        captured = self.capture()
        [entry] = captured.manifest['pipelines'][0]['integration']['transformers']
        self.assertEqual(entry['uuid'], transformer.uuid)
        self.assertEqual(entry['per_call'], 500)
        self.assertTrue(entry['file'].endswith(f'{transformer.uuid}.py'))
        self.assertEqual(len(entry['sha256']), 64)
        # Its worker: Python, MageML's runner of transformers, pandas.
        self.assertTrue(captured.needs_python)
        self.assertIn('pandas', captured.requirements)

    def test_a_transformer_a_service_cannot_run_is_refused_by_name(self):
        self.transformed(configuration=dict(records_per_call='lots'))
        with self.assertRaises(ExportError) as raised:
            self.capture()
        self.assertIn('records_per_call must be a positive whole number',
                      '\n'.join(raised.exception.problems))
