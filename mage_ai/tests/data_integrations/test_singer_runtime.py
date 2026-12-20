"""Which program runs a Singer connector: the engine's, for the connectors it has, unless the
Python fallback is asked for; else MageML's Python one."""
import os
import stat
import sys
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


class ConnectorExtrasTest(TestCase):
    """mage-integrations installs the shared code; each Python connector's libraries are an
    extra of it, which a run without them names."""

    ROOT = os.path.normpath(
        os.path.join(os.path.dirname(__file__), '..', '..', '..', 'mage_integrations'))

    def extras(self):
        import tomllib

        with open(os.path.join(self.ROOT, 'pyproject.toml'), 'rb') as f:
            return tomllib.load(f)['project']['optional-dependencies']

    def test_a_connector_without_its_libraries_names_its_extra(self):
        snowflake = '/site-packages/mage_integrations/destinations/snowflake/__init__.py'
        with patch.object(singer_runtime, '_installed', return_value=False):
            with self.assertRaisesRegex(singer_runtime.SingerRuntimeError,
                                        r'uv pip install "mage-integrations\[snowflake\]"'):
                singer_runtime.program('destination', 'snowflake', snowflake, snowflake)
            # A project's own connector runs as it is.
            self.assertEqual(
                singer_runtime.program('destination', 'snowflake', '/p/snowflake.py',
                                       snowflake),
                [PYTHON_COMMAND, '/p/snowflake.py'])
        titanic = '/site-packages/mage_integrations/sources/titanic/__init__.py'
        with patch.object(singer_runtime, '_installed', return_value=False):
            self.assertEqual(singer_runtime.program('source', 'titanic', titanic, titanic),
                             [PYTHON_COMMAND, titanic])

    def test_the_docs_list_every_extra(self):
        """The overview's table of extras: an extra removed with its connector stayed listed."""
        import re

        docs = os.path.join(self.ROOT, '..', 'docs', 'data-integrations', 'overview.mdx')
        if not os.path.exists(docs):
            self.skipTest('the docs are not in this checkout')
        with open(docs) as f:
            listed = set(re.findall(r'^\| `([a-z0-9-]+)` \|', f.read(), re.M))
        self.assertEqual(listed, set(self.extras()) - {'all'})

    def test_every_extra_named_exists_and_all_installs_each(self):
        extras = self.extras()
        named = {extra for extra, _ in singer_runtime.CONNECTOR_EXTRAS.values()}
        self.assertEqual(named - set(extras), set())
        # singer-python, the engine connectors' Python fallback, is installed on its own:
        # the images that install `all` stay without it.
        self.assertEqual(
            {e.split('[')[1].rstrip(']') for e in extras['all']},
            set(extras) - {'all', 'singer-python'},
        )

    def test_every_connector_that_imports_more_than_the_shared_code_has_an_extra(self):
        import ast
        import sys
        import warnings

        package = os.path.join(self.ROOT, 'mage_integrations')
        # What mage-integrations and mage-ml install for every connector.
        shared = set(sys.stdlib_module_names) | {
            '__future__', 'mage_integrations', 'mage_ai', 'singer', 'backoff',
            'fastjsonschema', 'jsonschema', 'pyarrow', 'dateutil', 'pytz', 'yaml',
            'requests', 'simplejson', 'pandas', 'polars', 'numpy', 'typing_extensions',
            'ciso8601', 'urllib3',
        }
        # What a connector imports through its connection module.
        connections = {'airtable': 'airtable', 'bigquery': 'bigquery', 'couchbase': 'couchbase',
                       'doris': 'doris', 'google_analytics': 'google_analytics',
                       'google_cloud_storage': 'google_cloud_storage',
                       'google_search_console': 'google_search_console',
                       'google_sheets': 'google_sheets', 'oracledb': 'oracledb',
                       'redshift': 'redshift', 'snowflake': 'snowflake',
                       'teradata': 'teradata', 'trino': 'trino'}

        def third_party(folder):
            found = set()
            for root, _, files in os.walk(folder):
                inside = os.path.relpath(root, package).split(os.sep)
                if 'tests' in inside or '__pycache__' in inside:
                    continue
                for name in files:
                    if not name.endswith('.py'):
                        continue
                    with open(os.path.join(root, name)) as f, warnings.catch_warnings():
                        # A connector's file has an escape Python warns about.
                        warnings.simplefilter('ignore', SyntaxWarning)
                        tree = ast.parse(f.read())
                    for node in ast.walk(tree):
                        if isinstance(node, ast.Import):
                            found |= {a.name.split('.')[0] for a in node.names}
                        elif isinstance(node, ast.ImportFrom) and node.level == 0:
                            found.add((node.module or '').split('.')[0])
            return found - shared - {''}

        unnamed = []
        for role in ('source', 'destination'):
            folder = os.path.join(package, f'{role}s')
            for uuid in sorted(os.listdir(folder)):
                path = os.path.join(folder, uuid)
                if not os.path.isfile(os.path.join(path, '__init__.py')):
                    continue
                needs = third_party(path)
                if uuid in connections:
                    needs |= third_party(os.path.join(package, 'connections',
                                                      connections[uuid]))
                # Folders of the Python programs that vendor their test helpers.
                needs -= {'base', 'ipdb', 'pytest', 'tap_tester', 'tap_zendesk', 'dremio',
                          'pyodbc'}
                # The engine runs these; their Python programs are the singer-python
                # fallback (checked below).
                if singer_runtime.engine_only(role, uuid) or uuid == 'delta_lake':
                    continue
                if needs and (role, uuid) not in singer_runtime.CONNECTOR_EXTRAS:
                    unnamed.append(f'{role} {uuid}: {sorted(needs)}')
        self.assertEqual(unnamed, [])

    def test_the_python_fallback_extra_installs_what_its_programs_import(self):
        """Each engine connector's Python program imports only what mage-integrations, mage-ml
        and the singer-python extra install."""
        import ast
        import importlib.metadata
        import re
        import sys
        import tomllib
        import warnings

        with open(os.path.join(self.ROOT, 'pyproject.toml'), 'rb') as f:
            project = tomllib.load(f)['project']
        with open(os.path.join(self.ROOT, '..', 'pyproject.toml'), 'rb') as f:
            mage = tomllib.load(f)['project']

        def names(requirements):
            return {re.split(r'[<>=~!\[; ]', r, maxsplit=1)[0].lower().replace('_', '-')
                    for r in requirements}

        listed = (names(project['dependencies'])
                  | names(project['optional-dependencies']['singer-python'])
                  | names(mage['dependencies']))
        # With what they install in turn (boto3 installs botocore).
        installed, todo = set(), list(listed)
        while todo:
            name = todo.pop()
            if name in installed:
                continue
            installed.add(name)
            try:
                requires = importlib.metadata.requires(name) or []
            except importlib.metadata.PackageNotFoundError:
                continue
            todo += [n for n in names(r for r in requires if 'extra ==' not in r)
                     if n not in installed]
        distributions = importlib.metadata.packages_distributions()
        package = os.path.join(self.ROOT, 'mage_integrations')
        missing = []
        for role, uuids in singer_runtime.ENGINE_ONLY.items():
            for uuid in uuids:
                folders = [os.path.join(package, f'{role}s', uuid)]
                if role == 'source' and uuid == 'dynamodb':
                    folders.append(os.path.join(package, 'sources', 'mongodb'))
                connection = os.path.join(package, 'connections', uuid)
                if os.path.isdir(connection):
                    folders.append(connection)
                modules = set()
                for folder in folders:
                    for root, _, files in os.walk(folder):
                        if 'tests' in root.split(os.sep) or '__pycache__' in root:
                            continue
                        for name in files:
                            if not name.endswith('.py'):
                                continue
                            with open(os.path.join(root, name)) as f, \
                                    warnings.catch_warnings():
                                warnings.simplefilter('ignore', SyntaxWarning)
                                tree = ast.parse(f.read())
                            for node in ast.walk(tree):
                                if isinstance(node, ast.Import):
                                    modules |= {a.name.split('.')[0] for a in node.names}
                                elif isinstance(node, ast.ImportFrom) and node.level == 0:
                                    modules.add((node.module or '').split('.')[0])
                modules -= set(sys.stdlib_module_names) | {'', '__future__', 'mage_integrations',
                                                           'mage_ai', 'singer'}
                for module in sorted(modules):
                    dists = {d.lower().replace('_', '-')
                             for d in distributions.get(module, [])}
                    if not dists:
                        missing.append(f'{role} {uuid}: {module} (not installed here)')
                    elif not dists & installed:
                        missing.append(f'{role} {uuid}: {module} ({sorted(dists)})')
        self.assertEqual(missing, [])


class PythonFallbackTest(TestCase):
    """The engine's connectors run on their Python programs only when asked, and an engine
    run's failure says how."""

    SOURCE = os.path.join(
        os.path.dirname(singer_runtime.__file__), '..', '..', 'mage_integrations',
        'mage_integrations', 'sources', 'postgresql', '__init__.py')

    def setUp(self):
        singer_runtime._engine.cache_clear()
        singer_runtime.engine_connectors.cache_clear()
        env = {k: v for k, v in os.environ.items() if k != singer_runtime.RUNTIME_ENV}
        environment = patch.dict(os.environ, env, clear=True)
        environment.start()
        self.addCleanup(environment.stop)

    def test_the_config_or_the_server_asks_for_the_python_program(self):
        source = os.path.abspath(self.SOURCE)
        with patch.object(singer_runtime, '_installed', return_value=True):
            self.assertEqual(
                singer_runtime.program('source', 'postgresql', source, source,
                                       config=dict(singer_runtime='python')),
                [PYTHON_COMMAND, source])
            with patch.dict(os.environ, {'MAGE_SINGER_RUNTIME': 'Python'}):
                self.assertEqual(singer_runtime.program('source', 'postgresql', source, source),
                                 [PYTHON_COMMAND, source])
                # The connector's config wins.
                with patch.object(singer_runtime, '_engine_program',
                                  return_value=['engine']) as engine:
                    self.assertEqual(
                        singer_runtime.program('source', 'postgresql', source, source,
                                               config=dict(singer_runtime='engine')),
                        ['engine'])
                    engine.assert_called_once()

    def test_asking_without_the_extra_or_with_another_value_says_what_to_do(self):
        source = os.path.abspath(self.SOURCE)
        with patch.object(singer_runtime, '_installed', return_value=False):
            with self.assertRaisesRegex(singer_runtime.SingerRuntimeError,
                                        r'uv pip install "mage-ml\[singer-python\]"'):
                singer_runtime.program('source', 'postgresql', source, source,
                                       config=dict(singer_runtime='python'))
        with self.assertRaisesRegex(singer_runtime.SingerRuntimeError, 'engine or python'):
            singer_runtime.program('source', 'postgresql', source, source,
                                   config=dict(singer_runtime='rust'))

    def test_an_engine_failure_says_how_to_run_the_python_program(self):
        engine_args = ['/bin/mage-service', 'singer', 'destination', 'mysql', '--state', 's']
        failed = singer_runtime.run_failed(3, 'cmd', engine_args, 'destination', 'mysql')
        self.assertIsInstance(failed, singer_runtime.subprocess.CalledProcessError)
        self.assertIn('mage-ml[singer-python]', str(failed))
        self.assertIn('singer_runtime: python', str(failed))
        python_args = [PYTHON_COMMAND, '/x/destinations/mysql/__init__.py']
        self.assertNotIn('singer-python',
                         str(singer_runtime.run_failed(3, 'cmd', python_args, 'destination',
                                                       'mysql')))
        message = singer_runtime.explain_failure('broken', engine_args, 'destination', 'mysql')
        self.assertTrue(message.startswith('broken\n\n'))
        self.assertIn('Please report', message)
        # A connector without a Python program, and a Python run, are left as they are.
        self.assertEqual(singer_runtime.explain_failure('broken', python_args, 'destination',
                                                        'mysql'), 'broken')
        self.assertEqual(singer_runtime.explain_failure('broken', engine_args, 'destination',
                                                        'snowflake'), 'broken')
        mssql = singer_runtime.explain_failure('broken', engine_args, 'source', 'mssql')
        self.assertIn('ODBC driver 18', mssql)

    def test_every_engine_connector_has_its_python_program_and_libraries_named(self):
        root = os.path.join(os.path.dirname(singer_runtime.__file__), '..', '..',
                            'mage_integrations', 'mage_integrations')
        for role, uuids in singer_runtime.ENGINE_ONLY.items():
            for uuid in uuids:
                # Its README and templates, which the editor shows.
                folder = os.path.join(root, f'{role}s', uuid)
                self.assertTrue(os.path.isdir(os.path.join(folder, 'templates')),
                                f'{role} {uuid}')
                if (role, uuid) in singer_runtime.ENGINE_NATIVE:
                    continue
                self.assertTrue(os.path.isfile(os.path.join(folder, '__init__.py')),
                                f'{role} {uuid}')
                self.assertIn((role, uuid), singer_runtime.FALLBACK_MODULES)
        self.assertEqual(
            set(singer_runtime.FALLBACK_MODULES) | singer_runtime.ENGINE_NATIVE,
            {(r, u) for r, uuids in singer_runtime.ENGINE_ONLY.items() for u in uuids})

    def test_an_engine_native_connector_says_it_has_no_python_program(self):
        with self.assertRaises(singer_runtime.SingerRuntimeError) as raised:
            singer_runtime.program('source', 'clickhouse', '/x/sources/clickhouse/__init__.py',
                                   config={singer_runtime.RUNTIME_KEY: 'python'})
        self.assertIn('runs on the engine only', str(raised.exception))


class InterpreterTest(TestCase):
    def test_a_python_connector_runs_on_the_python_mageml_runs_on(self):
        # It ran as python3 from PATH: with MageML in a virtual environment that is not
        # activated (uv tool install, a service), the Amplitude source's connection test
        # failed with "No module named 'singer'".
        amplitude = '/x/sources/amplitude/__init__.py'
        with patch.object(singer_runtime, 'missing_extra', return_value=None):
            command = singer_runtime.program('source', 'amplitude', amplitude)
        self.assertEqual(command, [sys.executable, amplitude])
        self.assertNotEqual(command[0], 'python3')
