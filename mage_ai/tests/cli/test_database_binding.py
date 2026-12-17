"""
A CLI command binds the metadata database of the project it was given, not of the folder it
runs in. The database is opened when mage_ai.orchestration.db is first imported, for the
project set at that moment; a command that imported a module loading it before setting its
project (mage triggers create imported Pipeline first) wrote to `<data dir>/<current
folder>/mage-ai.db`. The documented `mage triggers create demo example_pipeline`, run beside
`demo`, made a trigger the project's server never saw (Linux campaign, L-060; in 0.9.0).
"""
import ast
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CLI = Path(__file__).resolve().parents[2] / 'cli'
SETUP_CALLS = {'_setup', 'setup', 'set_repo_path', '_approvals_setup', '_project'}


def _called(node) -> str:
    func = node.func
    return func.id if isinstance(func, ast.Name) else getattr(func, 'attr', '')


def imports_before_setup():
    """(file, function, module) for each import a command makes before setting its project."""
    found = []
    for path in sorted(CLI.glob('*.py')):
        tree = ast.parse(path.read_text())
        for function in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
            setups = [n.lineno for n in ast.walk(function)
                      if isinstance(n, ast.Call) and _called(n) in SETUP_CALLS]
            if not setups or function.name in SETUP_CALLS:
                continue
            first = min(setups)
            for statement in function.body:
                if statement.lineno >= first:
                    break
                if isinstance(statement, ast.ImportFrom) and statement.module and \
                        statement.module.startswith('mage_ai'):
                    found.append((path.name, function.name, statement.module))
    return found


def loads_the_database(module: str) -> bool:
    code = (f'import sys\nimport {module}\n'
            "print('mage_ai.orchestration.db' in sys.modules)")
    env = {k: v for k, v in os.environ.items() if k not in ('ENV', 'PYTEST_XDIST_WORKER')}
    with tempfile.TemporaryDirectory() as folder:
        env['MAGE_DATA_DIR'] = folder
        done = subprocess.run([sys.executable, '-c', code], cwd=folder, env=env,
                              capture_output=True, text=True, timeout=300)
    if done.returncode != 0:
        raise AssertionError(f'importing {module} failed: {done.stderr[-2000:]}')
    return done.stdout.strip().endswith('True')


class DatabaseBindingTest(unittest.TestCase):
    def test_no_command_loads_the_database_before_setting_its_project(self):
        found = imports_before_setup()
        self.assertTrue(found)
        loading = {module for module in {m for _, _, m in found} if loads_the_database(module)}
        offenders = sorted(f'{f}: {fn} imports {m}' for f, fn, m in found if m in loading)
        self.assertEqual(offenders, [])

    def test_a_trigger_made_beside_the_project_is_in_its_database(self):
        with tempfile.TemporaryDirectory() as work:
            env = {k: v for k, v in os.environ.items()
                   if k not in ('ENV', 'PYTEST_XDIST_WORKER', 'MAGE_DATABASE_CONNECTION_URL')}
            env['MAGE_DATA_DIR'] = str(Path(work, 'data'))

            def mage(*args):
                return subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', *args],
                                      cwd=work, env=env, capture_output=True, text=True,
                                      timeout=300)

            self.assertEqual(mage('init', 'demo').returncode, 0)
            made = mage('triggers', 'create', 'demo', 'example_pipeline', '--name', 'nightly',
                        '--schedule', '@daily')
            self.assertEqual(made.returncode, 0, made.stdout + made.stderr)
            self.assertEqual(sorted(p.name for p in Path(work, 'data').iterdir()), ['demo'])
            listed = mage('triggers', 'list', 'demo')
            self.assertIn('nightly', listed.stdout, listed.stdout + listed.stderr)

    def test_shares_read_their_versions_from_the_database(self):
        # mage shares read the datasets' block runs with no database session:
        # AttributeError: 'NoneType' object has no attribute 'query'.
        with tempfile.TemporaryDirectory() as work:
            env = {k: v for k, v in os.environ.items()
                   if k not in ('ENV', 'PYTEST_XDIST_WORKER', 'MAGE_DATABASE_CONNECTION_URL')}
            env['MAGE_DATA_DIR'] = str(Path(work, 'data'))

            def mage(*args):
                return subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', *args],
                                      cwd=work, env=env, capture_output=True, text=True,
                                      timeout=300)

            self.assertEqual(mage('init', 'demo').returncode, 0)
            Path(work, 'demo', 'datasets.yaml').write_text(
                'datasets:\n  - id: titanic\n    pipeline: example_pipeline\n'
                '    block: load_titanic\n')
            Path(work, 'demo', 'shares.yaml').write_text(
                'shares:\n  - name: partners\n    tables:\n      - dataset: titanic\n'
                '    recipients: [acme]\n')
            listed = mage('shares', 'demo')
            self.assertEqual(listed.returncode, 0, listed.stdout + listed.stderr)
            self.assertIn('default.titanic  dataset titanic', listed.stdout)
            self.assertIn('recipient acme: no token', listed.stdout)
