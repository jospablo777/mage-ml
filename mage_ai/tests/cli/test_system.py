"""
`mage config`, `mage status` and `mage doctor` (rust/mageml_cli/src/system.rs, CLI4): the
Rust CLI resolves the outputs folder and the metadata database as MageML does (compared with
the Python resolution for each way of setting them), status reports the server, scheduler,
runs and database, and doctor names each problem with its fix and exits 1 when one must be
fixed.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.tests.cli.test_rust_cli import binary

MINIMAL_METADATA = 'project_type: standalone\n'


class SystemCommandsTest(unittest.TestCase):
    def setUp(self):
        self.binary = binary()
        if self.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed')
            self.skipTest('mage-cli is not built')
        self.work = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.work, True)
        self.project = self.work / 'shop'
        self.project.mkdir()
        (self.project / 'metadata.yaml').write_text(MINIMAL_METADATA)
        self.home = self.work / 'home'
        self.home.mkdir()

    def env(self, **extra):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(('MAGE_', 'DB_', 'LOGS_DIR', 'AWS_DB', 'AZURE_SECRET'))
               and k not in ('ENV',)}
        env.update(HOME=str(self.home), MAGE_CLI_PYTHON=sys.executable)
        env.update(extra)
        return env

    def rust(self, *args, env=None):
        return subprocess.run([self.binary, *args], capture_output=True, text=True,
                              env=env or self.env(), cwd=str(self.work), timeout=120)

    def python_config(self, env):
        answer = subprocess.run(
            [sys.executable, '-m', 'mage_ai.cli.python_cli', 'config', str(self.project),
             '--json'], capture_output=True, text=True, env=dict(env, MAGE_CLI='python'),
            cwd=str(self.work), timeout=300)
        self.assertEqual(answer.returncode, 0, answer.stderr[-2000:])
        return {k: v['value'] for k, v in json.loads(answer.stdout).items()}

    def test_settings_resolve_as_mageml_resolves_them(self):
        cases = {
            'environment': dict(MAGE_DATA_DIR=str(self.work / 'data'),
                                MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/m.db'),
            'default': {},
            'relative variables_dir': 'variables_dir: outputs\n',
            'absolute variables_dir': f'variables_dir: {self.work}/elsewhere\n',
            'home variables_dir': 'variables_dir: ~/mage_outputs\n',
            'postgres settings': dict(DB_USER='mage', DB_PASS='s3cr:et', DB_NAME='mage',
                                      DB_HOST='127.0.0.1', DB_PORT='1'),
            'logs folder': dict(LOGS_DIR_PATH=str(self.work / 'logs')),
        }
        for name, case in cases.items():
            with self.subTest(case=name):
                metadata = MINIMAL_METADATA
                extra = {}
                if isinstance(case, str):
                    metadata += case
                else:
                    extra = case
                (self.project / 'metadata.yaml').write_text(metadata)
                env = self.env(**extra)
                rust = self.rust('config', str(self.project), '--json', env=env)
                self.assertEqual(rust.returncode, 0, rust.stderr)
                found = {k: v['value'] for k, v in json.loads(rust.stdout).items()}
                expected = self.python_config(env)
                for key in ('project', 'variables_dir', 'database', 'logs_dir'):
                    self.assertEqual(found[key], expected[key], key)
                self.assertNotIn('s3cr', rust.stdout)

    def test_status(self):
        env = self.env(MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/none.db')
        answer = self.rust('status', str(self.project), '--port', '1', '--json', env=env)
        self.assertEqual(answer.returncode, 0, answer.stderr)
        items = {i['name']: i for i in json.loads(answer.stdout)}
        self.assertEqual(items['Server']['state'], 'off')
        self.assertIn('mage start', items['Server']['detail'])
        # No database yet: said, with what to do.
        self.assertEqual(items['Database']['state'], 'error')
        self.assertIn('has the server run in this project', items['Database']['detail'])
        bad = self.rust('status', str(self.project), '--port', 'x', env=env)
        self.assertEqual(bad.returncode, 2)

    def test_doctor_names_each_problem_and_its_fix(self):
        env = self.env(MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/none.db')
        answer = self.rust('doctor', str(self.project), '--json', env=env)
        checks = {c['name']: c for c in json.loads(answer.stdout)}
        self.assertEqual(checks['Project']['state'], 'ok')
        self.assertEqual(checks['Python']['state'], 'ok')
        self.assertEqual(checks['MageML']['state'], 'ok')
        self.assertEqual(checks['Database']['state'], 'warning')
        self.assertIn('mage start', checks['Database']['fix'])
        self.assertEqual(answer.returncode, 0)

        missing = self.rust('doctor', str(self.work / 'nowhere'), env=env)
        self.assertEqual(missing.returncode, 1)
        self.assertIn('✖ Project', missing.stdout)
        self.assertIn('mage init', missing.stdout)
        broken = self.rust('doctor', str(self.project), '--json',
                           env=self.env(MAGE_CLI_PYTHON='/nonexistent/python'))
        python = {c['name']: c for c in json.loads(broken.stdout)}['Python']
        self.assertEqual(python['state'], 'error')
        self.assertIn('MAGE_CLI_PYTHON', python['fix'])
        self.assertEqual(broken.returncode, 1)

    def test_doctor_sees_a_database_without_mageml_s_tables(self):
        """A missing table reads as no rows, for runs and triggers; doctor's check of the
        tables read it so too and said the database was fine (Linux campaign)."""
        import sqlite3

        path = self.work / 'empty.db'
        with sqlite3.connect(path) as connection:
            connection.execute('CREATE TABLE other (id INTEGER)')
        env = self.env(MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}')
        answer = self.rust('doctor', str(self.project), '--json', env=env)
        database = {c['name']: c for c in json.loads(answer.stdout)}['Database']
        self.assertEqual(database['state'], 'error', database)
        self.assertIn('has no MageML tables', database['detail'])
        self.assertIn('mage start', database['fix'])

    def test_doctor_names_rows_kept_under_a_path_that_does_not_exist(self):
        """L-285: a project restored or moved to another path sees none of the triggers,
        secrets and jobs the database keeps under its old path."""
        import sqlite3

        path = self.work / 'moved.db'
        gone = str(self.work / 'gone' / 'shop')
        with sqlite3.connect(path) as connection:
            connection.execute('CREATE TABLE pipeline_schedule (id INTEGER, repo_path TEXT)')
            connection.execute('CREATE TABLE secret (id INTEGER, repo_name TEXT)')
            connection.execute('CREATE TABLE generic_job (id INTEGER, repo_path TEXT)')
            connection.executemany('INSERT INTO pipeline_schedule VALUES (?, ?)',
                                   [(1, gone), (2, gone), (3, str(self.project))])
            connection.execute('INSERT INTO secret VALUES (1, ?)', (gone,))
        env = self.env(MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}')
        answer = self.rust('doctor', str(self.project), '--json', env=env)
        moved = {c['name']: c for c in json.loads(answer.stdout)}['Moved project']
        self.assertEqual(moved['state'], 'warning', moved)
        self.assertIn(f'2 trigger(s), 1 secret(s), 0 job(s) are kept under {gone}',
                      moved['detail'])
        self.assertIn(f'mage db repoint {self.project} --from {gone}', moved['fix'])


class PythonFallbackTest(unittest.TestCase):
    def test_status_and_doctor_say_they_need_the_rust_cli(self):
        for command in ('status', 'doctor', 'tui'):
            with self.subTest(command=command):
                answer = CliRunner().invoke(app, [command, '.'])
                self.assertEqual(answer.exit_code, 1)
                self.assertIn('mageml-cli', answer.output)
