"""
Streams run on this machine (R3 step 4): the export's local mode lets a triggered or editor
run use what an image refuses. Secrets written in a stream block's settings or in its
io_config.yaml profile become references to variables the engine is started with, a
credentials file the variable its client reads, a certificate file its contents, and
RabbitMQ's auto_ack is left out; an image still refuses each. Mapping settings that are not
mappings are refused with a message instead of a crash (I-779).
"""
import shutil
import tempfile
import textwrap
from pathlib import Path
from types import SimpleNamespace

from mage_ai.pipeline_services.export import connectors
from mage_ai.pipeline_services.export.base import Capture
from mage_ai.tests.base_test import TestCase


class LocalStreamExportTest(TestCase):
    def setUp(self):
        super().setUp()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, True)

    def settings(self, yaml_text, role='sink', local=True, io_config=None):
        if io_config is not None:
            (self.folder / 'io_config.yaml').write_text(textwrap.dedent(io_config))
        path = self.folder / 'block.yaml'
        path.write_text(textwrap.dedent(yaml_text))
        capture = Capture(name='t', project=self.folder, manifest={}, local=local)
        block = SimpleNamespace(uuid='orders_out', language='yaml', file_path=str(path),
                                configuration={}, upstream_block_uuids=[])
        problems = []
        kinds = connectors.STREAM_SOURCES if role == 'source' else connectors.STREAM_SINKS
        found = connectors._stream_connector_settings(
            block, kinds, role, SimpleNamespace(uuid='p', variables={}), capture, problems)
        return found, capture, problems

    def test_a_written_password_goes_to_the_engines_environment(self):
        yaml_text = '''
            connector_type: postgres
            host: localhost
            port: 5432
            database: shop
            username: app
            password: 's3cret'
            schema: public
            table: orders
        '''
        found, capture, problems = self.settings(yaml_text)
        self.assertEqual(problems, [])
        self.assertEqual(found['config']['password'],
                         {'$parts': [{'env': 'MAGE_LOCAL_ORDERS_OUT_PASSWORD'}]})
        self.assertEqual(capture.local_env, {'MAGE_LOCAL_ORDERS_OUT_PASSWORD': 's3cret'})
        # An image refuses it, as before.
        _, image, problems = self.settings(yaml_text, local=False)
        self.assertTrue(any('password is written in the file' in p for p in problems))
        self.assertEqual(image.local_env, {})

    def test_nested_secrets_files_and_auto_ack(self):
        credentials = self.folder / 'key.json'
        credentials.write_text('{}')
        found, capture, problems = self.settings(f'''
            connector_type: google_cloud_pubsub
            project_id: shop
            topic_id: orders
            path_to_credentials_json_file: {credentials}
        ''')
        self.assertEqual(problems, [])
        self.assertNotIn('path_to_credentials_json_file', found['config'])
        self.assertEqual(capture.local_env['GOOGLE_APPLICATION_CREDENTIALS'], str(credentials))

        found, capture, problems = self.settings('''
            connector_type: rabbitmq
            connection_host: localhost
            connection_port: 5672
            queue_name: orders
            username: app
            password: hidden
            consume_config:
              auto_ack: true
              exclusive: false
        ''', role='source')
        self.assertEqual(problems, [])
        self.assertEqual(capture.local_env['MAGE_LOCAL_ORDERS_OUT_PASSWORD'], 'hidden')
        self.assertTrue(any('auto_ack is left out' in note for note in capture.notes))

    def test_a_profiles_written_secret_for_a_python_sink(self):
        found, capture, problems = self.settings('''
            connector_type: snowflake
            profile: default
            config:
              table_name: orders
        ''', io_config='''
            version: 0.1.1
            default:
              SNOWFLAKE_USER: app
              SNOWFLAKE_PASSWORD: hidden
              SNOWFLAKE_ACCOUNT: shop
        ''')
        self.assertEqual(problems, [])
        profile = found['config']['sink']['io_config']
        variable = 'MAGE_LOCAL_ORDERS_OUT_IO_CONFIG_SNOWFLAKE_PASSWORD'
        self.assertEqual(profile['SNOWFLAKE_PASSWORD'], {'$parts': [{'env': variable}]})
        self.assertEqual(profile['SNOWFLAKE_USER'], 'app')
        self.assertEqual(
            capture.local_env['MAGE_LOCAL_ORDERS_OUT_IO_CONFIG_SNOWFLAKE_PASSWORD'], 'hidden')

    def test_only_secret_names_move(self):
        yaml_text = '''
            connector_type: kafka
            bootstrap_server: localhost:9092
            topic: orders
            security_protocol: SASL_SSL
            sasl_config:
              mechanism: OAUTHBEARER
              oauth_token_url: https://auth/token
              oauth_client_id: mage
              oauth_client_secret: hidden
              oauth_scope: kafka
        '''
        found, capture, problems = self.settings(yaml_text)
        self.assertEqual(problems, [])
        self.assertEqual(set(capture.local_env),
                         {'MAGE_LOCAL_ORDERS_OUT_SASL_CONFIG_OAUTH_CLIENT_SECRET'})
        self.assertEqual(found['config']['sasl_config']['oauth_client_id'], 'mage')
        # An image refuses the written client secret, as a written SASL password.
        _, _, problems = self.settings(yaml_text, local=False)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn('sasl_config.oauth_client_secret is written in the file', problems[0])

    def test_mapping_settings_that_are_not_mappings_are_refused(self):
        for key in ('serde_config', 'consume_config'):
            with self.subTest(key=key):
                _, _, problems = self.settings(f'''
                    connector_type: rabbitmq
                    connection_host: localhost
                    queue_name: orders
                    {key}: JSON
                ''', role='source')
                self.assertTrue(any(f'{key} is a mapping of settings' in p for p in problems),
                                problems)

    def test_a_nats_seed_and_credentials_password(self):
        found, capture, problems = self.settings('''
            connector_type: nats
            server_url: nats://localhost:4222
            subject: orders
            nkeys_seed_str: SUAEXAMPLESEED
            user_credentials: [app, hidden]
        ''')
        self.assertEqual(problems, [])
        self.assertEqual(found['config']['nkeys_seed_str'],
                         {'$parts': [{'env': 'MAGE_LOCAL_ORDERS_OUT_NKEYS_SEED_STR'}]})
        self.assertEqual(found['config']['user_credentials'], [
            'app', {'$parts': [{'env': 'MAGE_LOCAL_ORDERS_OUT_USER_CREDENTIALS'}]}])
        self.assertEqual(capture.local_env, {
            'MAGE_LOCAL_ORDERS_OUT_NKEYS_SEED_STR': 'SUAEXAMPLESEED',
            'MAGE_LOCAL_ORDERS_OUT_USER_CREDENTIALS': 'hidden',
        })
        # A credentials file is a path, not a secret: it stays.
        found, capture, problems = self.settings('''
            connector_type: nats
            server_url: nats://localhost:4222
            subject: orders
            user_credentials: /etc/nats/app.creds
        ''')
        self.assertEqual(problems, [])
        self.assertEqual(found['config']['user_credentials'], '/etc/nats/app.creds')
        self.assertEqual(capture.local_env, {})
