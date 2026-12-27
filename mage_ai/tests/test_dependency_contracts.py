"""
Contracts for the third-party libraries Mage calls directly.

Mage 0.9.79 pinned these to exact versions. This fork uses floors instead, so
the resolver can move and the APIs Mage depends on need coverage.

Web server coverage lives in mage_ai/tests/server/test_server_http_smoke.py.
"""
import re
import unittest
from datetime import timedelta
from importlib.metadata import PackageNotFoundError, version

from packaging.version import Version

from mage_ai.shared.dates import utc_now

# rich renders the help in color whenever it believes it is attached to a
# terminal, and it treats GitHub Actions as one. Colored output splits an option
# name across escape sequences, so "--host" arrives as "-", an escape, "-host".
ANSI_ESCAPE = re.compile(r'\x1b\[[0-9;]*m')

# Versions below these carry known CVEs. The downstream service used to enforce
# them with override-dependencies.
SECURITY_FLOORS = {
    'aiohttp': '3.14.3',
    'click': '8.3.3',
    'cryptography': '50.0.0',
    'GitPython': '3.1.59',
    'Jinja2': '3.1.6',
    'jupyter-server': '2.20.0',
    'PyJWT': '2.13.0',
    'requests': '2.33.0',
    'setuptools': '83.0.0',
    'tornado': '6.5.8',
    'typer': '0.18',
    'Werkzeug': '3.1.6',
}


class EngineVersionTest(unittest.TestCase):
    def test_the_engine_prints_its_wheels_version(self):
        # mage-service --version printed 0.1.0 whatever wheel it came from.
        import tomllib
        from pathlib import Path

        root = Path(__file__).resolve().parents[2]
        wheel = tomllib.loads((root / 'packages/mageml-engine/pyproject.toml').read_text())
        crate = tomllib.loads((root / 'mage_ai/pipeline_services/service/crates/service'
                               / 'Cargo.toml').read_text())
        self.assertEqual(crate['package']['version'], wheel['project']['version'])


class SecurityFloorTest(unittest.TestCase):
    def test_installed_versions_meet_floors(self):
        for package, floor in sorted(SECURITY_FLOORS.items()):
            with self.subTest(package=package):
                try:
                    installed = version(package)
                except PackageNotFoundError:
                    # Only an extra brings it (Werkzeug with dbt): not installed, no risk.
                    continue
                self.assertGreaterEqual(
                    Version(installed),
                    Version(floor),
                    '%s %s is below the %s security floor' % (package, installed, floor),
                )


class CliContractTest(unittest.TestCase):
    """typer and click back the whole CLI, including `mage start`."""

    def setUp(self):
        import typer.main
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        self.app = app
        # Registered names, not callback names. typer converts underscores to
        # dashes, so `clean_cached_variables` is exposed as clean-cached-variables.
        self.command_names = list(typer.main.get_command(app).commands)
        self.runner = CliRunner()

    def help_for(self, *arguments):
        result = self.runner.invoke(self.app, [*arguments, '--help'])

        self.assertEqual(result.exit_code, 0, result.output)

        return ANSI_ESCAPE.sub('', result.output)

    def test_root_help_succeeds(self):
        self.assertIn('Usage', self.help_for())

    def test_command_names_are_stable(self):
        # These are the public CLI surface. Renaming one breaks every caller.
        self.assertEqual(
            self.command_names,
            ['init', 'start', 'run', 'clean-cached-variables', 'clean-old-logs',
             'create-spark-cluster', 'contract-draft', 'contract-check', 'contract-compat',
             'run-diff', 'reproduce', 'reproduce-run', 'release-status', 'release-promote',
             'release-rollback', 'monitor-status', 'monitor-silence', 'partitions',
             'preview', 'approvals', 'approve', 'openapi', 'run-timeline', 'promote',
             'promotions', 'reports', 'apps', 'shares', 'spark-stream',
             'verify-fusion',
             'project-export', 'project-import', 'help', 'logs', 'health', 'config',
             'status', 'doctor', 'completions', 'tui', 'upgrade-check', 'r',
             'rust', 'examples', 'export', 'service', 'data', 'workers', 'golden', 'db',
             'storage', 'feature-store', 'triggers', 'secrets', 'variables', 'backfills', 'runs',
             'pipelines', 'agents', 'outputs'],
        )

    def test_rust_commands(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        output = CliRunner().invoke(app, ['rust', '--help']).output
        for name in ['init', 'build', 'status']:
            with self.subTest(command=name):
                self.assertIn(name, output)

    def test_r_commands(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        output = CliRunner().invoke(app, ['r', '--help']).output
        for name in ['init', 'sync', 'status']:
            with self.subTest(command=name):
                self.assertIn(name, output)

    def test_every_command_parses(self):
        # --help returns before the command body runs, so this covers argument
        # declaration and parsing without starting a server.
        for name in self.command_names:
            with self.subTest(command=name):
                self.help_for(name)

    def test_start_accepts_its_options(self):
        # The options every deployment passes.
        output = self.help_for('start')

        for option in ['--host', '--port', '--manage-instance', '--instance-type']:
            with self.subTest(option=option):
                self.assertIn(option, output)

    def test_typer_group_subclass_still_works(self):
        # mage_ai/cli/app.py subclasses TyperGroup to control command order.
        from typer.core import TyperGroup

        from mage_ai.cli.app import OrderCommands

        self.assertTrue(issubclass(OrderCommands, TyperGroup))

    def test_unknown_command_is_rejected(self):
        result = self.runner.invoke(self.app, ['not-a-real-command'])

        self.assertNotEqual(result.exit_code, 0)


class AuthenticationContractTest(unittest.TestCase):
    """PyJWT and bcrypt back sign-in and API tokens."""

    def test_jwt_token_round_trip(self):
        from mage_ai.authentication.oauth2 import decode_token, encode_token

        expires = utc_now() + timedelta(days=1)
        encoded = encode_token('some-token', expires)

        self.assertIsInstance(encoded, str)

        decoded = decode_token(encoded)
        self.assertEqual(decoded['token'], 'some-token')
        self.assertAlmostEqual(decoded['expires'], expires.timestamp(), places=3)

    def test_password_hash_round_trip(self):
        from mage_ai.authentication.passwords import (
            create_bcrypt_hash,
            generate_salt,
            verify_password,
        )

        salt = generate_salt()
        hashed = create_bcrypt_hash('correct horse battery staple', salt)

        self.assertTrue(verify_password('correct horse battery staple', hashed))
        self.assertFalse(verify_password('wrong password', hashed))


class TemplatingContractTest(unittest.TestCase):
    def test_jinja2_template_renders(self):
        # `from jinja2 import Template` is the form used in settings loading,
        # dbt caching and configuration options.
        from jinja2 import Template

        rendered = Template('{{ greeting }} {{ name }}').render(greeting='hello', name='mage')

        self.assertEqual(rendered, 'hello mage')

    def test_jinja2_callable_interpolation(self):
        # Repo settings are rendered with env_var() passed in as a callable.
        from jinja2 import Template

        rendered = Template('project: {{ env_var("MAGE_TEST_VAR") }}').render(
            env_var=lambda _name: 'value-from-env',
        )

        self.assertEqual(rendered, 'project: value-from-env')


class HttpClientContractTest(unittest.TestCase):
    def test_aiohttp_client_session_surface(self):
        # Used in project resources and usage statistics.
        import aiohttp

        self.assertTrue(hasattr(aiohttp, 'ClientSession'))
        self.assertTrue(hasattr(aiohttp.ClientSession, 'get'))
        self.assertTrue(hasattr(aiohttp.ClientSession, 'post'))
        self.assertTrue(hasattr(aiohttp, 'ClientError'))


class TornadoContractTest(unittest.TestCase):
    def test_surfaces_mage_subclasses(self):
        # Subclassed directly in mage_ai/server. Losing one breaks server import.
        import tornado.web
        import tornado.websocket

        for attr in ['Application', 'RequestHandler', 'StaticFileHandler', 'HTTPError']:
            with self.subTest(attr=attr):
                self.assertTrue(hasattr(tornado.web, attr))

        self.assertTrue(hasattr(tornado.websocket, 'WebSocketHandler'))


if __name__ == '__main__':
    unittest.main()


class SqlAlchemyPinTest(unittest.TestCase):
    def test_sqlalchemy_stays_on_the_tested_minor(self):
        """I-778: a fresh install resolved SQLAlchemy 2.1, whose postgresql:// driver is
        psycopg 3; MageML is tested on 2.0 and installs psycopg2."""
        import tomllib
        from pathlib import Path

        from packaging.requirements import Requirement
        from packaging.version import Version

        pyproject = tomllib.loads(
            (Path(__file__).resolve().parents[2] / 'pyproject.toml').read_text())
        [requirement] = [Requirement(r) for r in pyproject['project']['dependencies']
                         if r.lower().startswith('sqlalchemy')]
        self.assertFalse(requirement.specifier.contains(Version('2.1.0')))
        self.assertTrue(requirement.specifier.contains(Version('2.0.58')))


class OrjsonTest(unittest.TestCase):
    """L-042: orjson has unpatched critical advisories (PYSEC-2026-4403 to 4406): heap
    overflows in dumps and a key cache in loads that substitutes keys. Shiny (data apps),
    Trino, Chroma and Plotly import it; MageML installs Trail of Bits' fork, meteorjson,
    whose orjson extra makes every `import orjson` load the fork."""

    # Trail of Bits' example: orjson 3.13.0 reads this as {'admin': True}.
    PAYLOAD = b'{"admin":false,"group:tkim2bobgfja6gmln7n":true}'

    def test_an_orjson_import_reads_keys_as_written(self):
        import importlib.util
        import json
        import subprocess
        import sys

        if importlib.util.find_spec('orjson') is None:
            self.skipTest('no extra that brings orjson is installed')
        # A new interpreter, so that the import goes through site's startup files.
        result = subprocess.run(
            [sys.executable, '-c',
             'import json, sys, orjson; '
             'print(json.dumps(orjson.loads(sys.argv[1].encode())))',
             self.PAYLOAD.decode()],
            capture_output=True, check=True, text=True, timeout=60,
        )
        self.assertEqual(json.loads(result.stdout), json.loads(self.PAYLOAD))

    def test_the_lock_installs_the_fork_and_not_orjson(self):
        import tomllib
        from pathlib import Path

        lock = tomllib.loads(
            (Path(__file__).resolve().parents[2] / 'uv.lock').read_text())
        names = {package['name'] for package in lock['package']}
        self.assertNotIn('orjson', names)
        self.assertIn('meteorjson', names)
        self.assertIn('meteorjson-orjson', names)
