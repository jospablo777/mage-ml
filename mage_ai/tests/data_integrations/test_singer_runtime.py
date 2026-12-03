"""Which program runs a Singer connector: the engine's, for the connectors it has, else
MageML's Python one."""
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

    def engine(self, engine):
        env = {k: v for k, v in os.environ.items() if k != 'MAGE_ENGINE_PATH'}
        if engine:
            env['MAGE_ENGINE_PATH'] = engine
        return [
            patch.dict(os.environ, env, clear=True),
            patch('mage_ai.pipeline_services.engine.shutil.which', return_value=None),
            patch('mage_ai.pipeline_services.engine._executable',
                  side_effect=lambda p: str(p) == str(engine) and os.access(p, os.X_OK)),
        ]

    def run_with(self, engine=None, module=MODULE, standard=MODULE, uuid='postgresql',
                 role='destination'):
        patches = self.engine(engine)
        for patcher in patches:
            patcher.start()
        try:
            singer_runtime._engine.cache_clear()
            return singer_runtime.program(role, uuid, module, standard)
        finally:
            for patcher in reversed(patches):
                patcher.stop()

    def test_the_engines_connectors_run_on_it(self):
        engine = fake_engine(self.folder, destinations=('postgresql', 'mysql', 'kafka'))
        for role, uuid in (('destination', 'postgresql'), ('source', 'postgresql'),
                           ('source', 'mysql'), ('destination', 'kafka')):
            module = f'/site-packages/mage_integrations/{role}s/{uuid}/__init__.py'
            self.assertEqual(self.run_with(engine=engine, uuid=uuid, role=role, module=module,
                                           standard=module),
                             [engine, 'singer', role, uuid])

    def test_the_others_run_on_python_whatever_engine_there_is(self):
        engine = fake_engine(self.folder)
        snowflake = '/site-packages/mage_integrations/destinations/snowflake/__init__.py'
        self.assertEqual(self.run_with(engine=engine, uuid='snowflake', module=snowflake,
                                       standard=snowflake),
                         [PYTHON_COMMAND, snowflake])
        self.assertEqual(self.run_with(uuid='snowflake', module=snowflake, standard=snowflake),
                         [PYTHON_COMMAND, snowflake])

    def test_a_projects_own_connector_runs_as_it_is(self):
        engine = fake_engine(self.folder)
        custom = '/project/custom/postgresql.py'
        self.assertEqual(self.run_with(engine=engine, module=custom),
                         [PYTHON_COMMAND, custom])

    def test_without_the_engine_or_its_connector_the_reason_is_given(self):
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError,
                                    'not installed: uv pip install "mage-ml\\[integrations\\]"'):
            self.run_with()
        older = fake_engine(self.folder, destinations=('postgresql',))
        module = '/site-packages/mage_integrations/destinations/kafka/__init__.py'
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError,
                                    'it has: postgresql.*update it'):
            self.run_with(engine=older, uuid='kafka', module=module, standard=module)
        without_singer = fake_engine(tempfile.mkdtemp(), singer=False)
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'it has: none'):
            self.run_with(engine=without_singer)

    def test_commands_run_every_mode_on_the_engine(self):
        engine = fake_engine(self.folder)
        source = '/site-packages/mage_integrations/sources/postgresql/__init__.py'
        patches = self.engine(engine)
        for patcher in patches:
            patcher.start()
        self.addCleanup(lambda: [p.stop() for p in reversed(patches)])
        singer_runtime._engine.cache_clear()
        for flags in (['--discover'], ['--discover', '--discover_streams'],
                      ['--test_connection'], ['--count_records'], ['--load_sample_data'],
                      []):
            self.assertEqual(
                singer_runtime.command('source', 'postgresql', source,
                                       ['--config_json', '{"schema": "s"}', *flags]),
                [engine, 'singer', 'source', 'postgresql', '--config_json', '{"schema": "s"}',
                 *flags])
        self.assertEqual(
            singer_runtime.command('destination', 'postgresql', MODULE, ['--truncate_table'])[:4],
            [engine, 'singer', 'destination', 'postgresql'])
