"""Which program runs a Singer connector: the engine's Rust one, or MageML's Python one."""
import os
import stat
import tempfile
from unittest import TestCase
from unittest.mock import patch

from mage_ai.data_integrations import singer_runtime
from mage_ai.data_preparation.models.constants import PYTHON_COMMAND

MODULE = '/site-packages/mage_integrations/destinations/postgresql/__init__.py'


def fake_engine(folder: str, destinations=('postgresql',), singer=True) -> str:
    """An engine that answers `singer destination list` (or not, as an older one)."""
    path = os.path.join(folder, 'mage-service')
    # Both roles list the same connectors here.
    listed = '\\n'.join(destinations)
    if singer:
        body = f'printf "{listed}\\n"; exit 0'
    else:
        body = 'echo "unrecognized subcommand" >&2; exit 2'
    with open(path, 'w') as f:
        f.write(f'#!/bin/sh\nif [ "$1" = singer ] && [ "$3" = list ]; then {body}; fi\nexit 1\n')
    os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)
    return path


class SingerRuntimeTest(TestCase):
    def setUp(self):
        singer_runtime._engine.cache_clear()
        singer_runtime.engine_connectors.cache_clear()
        self.folder = tempfile.mkdtemp()

    def run_with(self, runtime=None, engine=None, module=MODULE, standard=MODULE,
                 uuid='postgresql', python_only=None, role='destination'):
        env = {k: v for k, v in os.environ.items()
               if k not in ('MAGE_SINGER_RUNTIME', 'MAGE_ENGINE_PATH')}
        if runtime:
            env['MAGE_SINGER_RUNTIME'] = runtime
        if engine:
            env['MAGE_ENGINE_PATH'] = engine
        with patch.dict(os.environ, env, clear=True), \
                patch('mage_ai.pipeline_services.engine.shutil.which', return_value=None), \
                patch('mage_ai.pipeline_services.engine._executable',
                      side_effect=lambda p: str(p) == str(engine) and os.access(p, os.X_OK)):
            singer_runtime._engine.cache_clear()
            return singer_runtime.program(role, uuid, module, standard, python_only=python_only)

    def test_auto_runs_the_engines_program_when_it_has_the_connector(self):
        engine = fake_engine(self.folder)
        self.assertEqual(self.run_with(engine=engine),
                         [engine, 'singer', 'destination', 'postgresql'])
        self.assertEqual(self.run_with(engine=engine, uuid='snowflake'),
                         [PYTHON_COMMAND, MODULE])

    def test_auto_runs_python_without_an_engine_or_with_an_older_one(self):
        self.assertEqual(self.run_with(), [PYTHON_COMMAND, MODULE])
        older = fake_engine(self.folder, singer=False)
        self.assertEqual(self.run_with(engine=older), [PYTHON_COMMAND, MODULE])

    def test_a_projects_own_connector_runs_as_it_is(self):
        engine = fake_engine(self.folder)
        custom = '/project/custom/postgresql.py'
        self.assertEqual(self.run_with(engine=engine, module=custom),
                         [PYTHON_COMMAND, custom])
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'custom destination'):
            self.run_with('rust', engine=engine, module=custom)

    def test_python_and_rust_are_what_they_say(self):
        engine = fake_engine(self.folder)
        self.assertEqual(self.run_with('python', engine=engine), [PYTHON_COMMAND, MODULE])
        self.assertEqual(self.run_with('RUST', engine=engine)[1:],
                         ['singer', 'destination', 'postgresql'])
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'no engine is installed'):
            self.run_with('rust')
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'it has: postgresql'):
            self.run_with('rust', engine=engine, uuid='mysql')
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'use auto, rust'):
            self.run_with('fast')

    def test_streams_the_engine_cannot_sync_run_on_python(self):
        engine = fake_engine(self.folder)
        reason = singer_runtime.needs_python(dict(replication_method='LOG_BASED'))
        self.assertIn('LOG_BASED', reason)
        self.assertIsNone(singer_runtime.needs_python(dict(replication_method='INCREMENTAL')))
        # The engine discovers again the streams that add new fields.
        self.assertIsNone(singer_runtime.needs_python(dict(auto_add_new_fields=True)))
        self.assertEqual(self.run_with(engine=engine, role='source', python_only=reason),
                         [PYTHON_COMMAND, MODULE])
        self.assertEqual(self.run_with(engine=engine, role='source')[1:],
                         ['singer', 'source', 'postgresql'])
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'LOG_BASED'):
            self.run_with('rust', engine=engine, role='source', python_only=reason)

    def test_configs_only_the_python_client_takes_run_on_python(self):
        stream = dict(replication_method='FULL_TABLE')
        self.assertIn('ssh_tunnel', singer_runtime.needs_python(
            stream, dict(connection_method='ssh_tunnel')))
        # The engine takes mysql-connector's TLS, timeout and time zone arguments.
        self.assertIsNone(singer_runtime.needs_python(
            stream, dict(conn_kwargs=dict(ssl_ca='/ca.pem'))))
        self.assertIsNone(singer_runtime.needs_python(
            stream, dict(connection_method='direct', conn_kwargs={})))
        for config in (dict(sqlalchemy_url='clickhouse://h/d'),
                       dict(sqlalchemy_url='clickhouse+native://h/d'),
                       dict(sqlalchemy_url='clickhouse+http://h/d?verify=false'),
                       dict(stream_maps={'s': None})):
            self.assertIsNotNone(singer_runtime.needs_python(stream, config), config)
        self.assertIsNone(singer_runtime.needs_python(
            stream, dict(sqlalchemy_url='clickhouse+http://u:p@h:8123/d?protocol=https')))

    def test_an_s3_role_runs_on_the_engine(self):
        self.assertIsNone(singer_runtime.needs_python(
            None, dict(bucket='b', role_arn='arn:aws:iam::1:role/r')))

    def test_commands_run_the_modes_the_engine_has_on_it(self):
        engine = fake_engine(self.folder)
        source = '/site-packages/mage_integrations/sources/postgresql/__init__.py'
        env = {k: v for k, v in os.environ.items()
               if k not in ('MAGE_SINGER_RUNTIME', 'MAGE_ENGINE_PATH')}
        env['MAGE_ENGINE_PATH'] = engine
        with patch.dict(os.environ, env, clear=True), \
                patch('mage_ai.pipeline_services.engine.shutil.which', return_value=None), \
                patch('mage_ai.pipeline_services.engine._executable',
                      side_effect=lambda p: str(p) == str(engine) and os.access(p, os.X_OK)):
            singer_runtime._engine.cache_clear()
            config = '{"schema": "s"}'

            def command(role, *arguments):
                return singer_runtime.command(role, 'postgresql',
                                              source if role == 'source' else MODULE,
                                              ['--config_json', config, *arguments])

            for flags in (['--discover'], ['--discover', '--discover_streams'],
                          ['--test_connection'], ['--count_records'], ['--load_sample_data']):
                self.assertEqual(command('source', *flags)[:4],
                                 [engine, 'singer', 'source', 'postgresql'], flags)
            self.assertEqual(command('destination', '--test_connection')[:3],
                             [engine, 'singer', 'destination'])
            # Templates run on Python, as does a config only Python takes.
            self.assertEqual(command('source', '--show_templates')[:2],
                             [PYTHON_COMMAND, source])
            config = '{"connection_method": "ssh_tunnel"}'
            self.assertEqual(command('source', '--discover')[:2], [PYTHON_COMMAND, source])

    def test_a_connector_that_runs_only_on_the_engine_never_falls_back(self):
        engine = fake_engine(self.folder, destinations=('postgresql', 'kafka'))
        module = '/site-packages/mage_integrations/destinations/kafka/__init__.py'
        self.assertEqual(self.run_with(engine=engine, uuid='kafka', module=module,
                                       standard=module),
                         [engine, 'singer', 'destination', 'kafka'])
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'not installed'):
            self.run_with(uuid='kafka', module=module, standard=module)
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'engine only'):
            self.run_with('python', engine=engine, uuid='kafka', module=module,
                          standard=module)
        older = fake_engine(tempfile.mkdtemp(), destinations=('postgresql',))
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'update it'):
            self.run_with(engine=older, uuid='kafka', module=module, standard=module)
