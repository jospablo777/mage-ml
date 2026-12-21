"""
L-298: an older MageML on a metadata database a newer one upgraded. The start printed
alembic's "Can't locate revision" traceback and went on, and `mage run` ran: the older code
on a schema it did not know. Both now stop and say what to do.
"""
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from mage_ai.orchestration.db.newer_database import VERSIONS, known_revisions

ROOT = Path(__file__).resolve().parents[4]
UNKNOWN = 'f00dfacefeed'


class NewerDatabaseTest(unittest.TestCase):
    def setUp(self):
        self.work = Path(tempfile.mkdtemp(prefix='newer_db_'))
        self.addCleanup(shutil.rmtree, self.work, True)
        self.env = dict(os.environ, MAGE_DATA_DIR=str(self.work / 'data'),
                        MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/mage.db',
                        DISABLE_AUTO_BROWSER_OPEN='1', PYTHONPATH=str(ROOT))
        self.env.pop('ENV', None)

    def python(self, code):
        return subprocess.run([sys.executable, '-c', code], cwd=self.work, env=self.env,
                              capture_output=True, text=True, timeout=300)

    def mage(self, *args):
        return subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', *args], cwd=self.work,
                              env=self.env, capture_output=True, text=True, timeout=300)

    def upgraded_by_a_newer_release(self):
        """A database migrated to this release's head, then to a revision it lacks."""
        migrated = self.python(
            'from mage_ai.server.server import migrate_metadata_database\n'
            'migrate_metadata_database()')
        self.assertEqual(migrated.returncode, 0, migrated.stderr[-3000:])
        with closing(sqlite3.connect(self.work / 'mage.db')) as connection:
            connection.execute('UPDATE alembic_version SET version_num = ?', (UNKNOWN,))
            connection.commit()

    def assert_refused(self, result):
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 1, output[-3000:])
        self.assertIn('upgraded by a newer MageML', output)
        self.assertIn(UNKNOWN, output)
        self.assertIn('restore the database from the backup', output)
        self.assertNotIn('Traceback', output)

    def test_the_server_start_stops(self):
        self.upgraded_by_a_newer_release()
        self.assert_refused(self.python(
            'from mage_ai.server.server import migrate_metadata_database\n'
            'migrate_metadata_database()\n'
            'print("started anyway")'))

    def test_mage_run_stops(self):
        self.assertEqual(self.mage('init', 'demo').returncode, 0)
        self.upgraded_by_a_newer_release()
        self.assert_refused(self.mage('run', 'demo', 'example_pipeline'))

    def test_a_database_of_this_release_starts(self):
        self.upgraded_by_a_newer_release()
        with closing(sqlite3.connect(self.work / 'mage.db')) as connection:
            head = max(known_revisions())
            connection.execute('UPDATE alembic_version SET version_num = ?', (head,))
            connection.commit()
        result = self.python(
            'from mage_ai.orchestration.db.newer_database import refuse_newer\n'
            'from mage_ai.orchestration.db import db_connection\n'
            'db_connection.start_session()\n'
            'refuse_newer(db_connection.session.connection())\n'
            'print("ok")')
        self.assertEqual(result.stdout.strip().splitlines()[-1:], ['ok'], result.stderr[-2000:])


class MigrationFilesTest(unittest.TestCase):
    def test_each_migration_file_starts_with_its_revision(self):
        # known_revisions reads the revisions from the file names, without alembic.
        names = [n for n in os.listdir(VERSIONS) if n.endswith('.py') and n != '__init__.py']
        self.assertTrue(names)
        for name in names:
            text = (Path(VERSIONS) / name).read_text(encoding='utf-8')
            revision = re.search(r"^revision\s*(?::\s*str\s*)?=\s*['\"]([0-9a-z]+)['\"]", text,
                                 re.MULTILINE)
            self.assertIsNotNone(revision, name)
            self.assertTrue(name.startswith(f'{revision.group(1)}_'), name)
            self.assertIn(revision.group(1), known_revisions())
