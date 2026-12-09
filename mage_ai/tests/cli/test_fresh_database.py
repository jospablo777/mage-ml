"""
Commands on a project whose server never started, so its metadata database has no tables:
they make the tables, as the server and mage run do, instead of failing with SQLAlchemy's
traceback (I-1035).
"""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def tables(database: Path) -> list:
    if not database.exists():
        return []
    with closing(sqlite3.connect(database)) as connection:
        return [row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")]


class FreshDatabaseTest(unittest.TestCase):
    def test_a_trigger_is_made_in_a_project_whose_server_never_started(self):
        work = Path(tempfile.mkdtemp(prefix='fresh_db_'))
        self.addCleanup(shutil.rmtree, work, True)
        env = dict(os.environ, MAGE_DATA_DIR=str(work / 'data'),
                   MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                   DISABLE_AUTO_BROWSER_OPEN='1', PYTHONPATH=str(ROOT))
        env.pop('ENV', None)

        def mage(*args):
            return subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', *args], cwd=work,
                                  env=env, capture_output=True, text=True, timeout=300)

        self.assertEqual(mage('init', 'demo').returncode, 0)
        # The file may exist with SQLite's header only (its journal mode is set on connect).
        self.assertEqual(tables(work / 'mage.db'), [])
        created = mage('triggers', 'create', 'demo', 'example_pipeline', '--name', 'nightly',
                       '--schedule', '@daily')
        self.assertEqual(created.returncode, 0, created.stdout + created.stderr)
        self.assertIn('Created trigger example_pipeline/nightly', created.stdout)
        self.assertNotIn('Traceback', created.stdout + created.stderr)
        on = mage('triggers', 'on', 'demo', 'nightly')
        self.assertEqual(on.returncode, 0, on.stdout + on.stderr)
        self.assertIn('inactive -> active', on.stdout)
