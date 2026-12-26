import os
import sqlite3
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import text

from mage_ai.orchestration import db
from mage_ai.orchestration.db import sqlite


def mountinfo(*mounts):
    """A /proc/self/mountinfo with one line per (mount point, file system type)."""
    return ''.join(
        f'{number} 1 0:{number} / {point} rw,relatime shared:1 - {kind} source rw\n'
        for number, (point, kind) in enumerate(mounts, start=20)
    )


class DatabaseFileTest(unittest.TestCase):
    def test_the_file_is_made_at_the_first_connection_and_private(self):
        # Importing MageML's models made it: commands that only read a project left an
        # empty database in the home folder.
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'mage-ai.db'
            with patch.object(db, 'db_connection_url', f'sqlite:///{path}'):
                engine = db._create_engine(f'sqlite:///{path}')
                self.addCleanup(engine.dispose)
                self.assertFalse(path.exists())
                self.assertFalse(db.metadata_database_exists())
                with engine.connect() as connection:
                    connection.execute(text('SELECT 1'))
                self.assertTrue(db.metadata_database_exists())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_other_databases_are_taken_to_exist(self):
        for url in ('postgresql://u:p@db/x', 'sqlite://'):
            with patch.object(db, 'db_connection_url', url):
                self.assertTrue(db.metadata_database_exists())


class JournalModeTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        environment = patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop(sqlite.JOURNAL_MODE_ENV_VAR, None)

    def with_mounts(self, *mounts):
        path = Path(self.folder.name) / 'mountinfo'
        path.write_text(mountinfo(*mounts))
        return patch.object(sqlite, '_MOUNTINFO', str(path)), patch.object(
            sqlite.sys, 'platform', 'linux')

    def test_the_deepest_mount_decides(self):
        source, platform = self.with_mounts(('/', 'ext4'), ('/mnt/share', 'nfs4'))
        with source, platform:
            self.assertTrue(sqlite.file_system_is_local('/home/shop/mage_data'))
            self.assertFalse(sqlite.file_system_is_local('/mnt/share/shop/mage_data'))
            self.assertFalse(sqlite.file_system_is_local('/mnt/share'))
            self.assertTrue(sqlite.file_system_is_local('/mnt/shared'))

    def test_a_mount_point_with_a_space_is_read(self):
        source, platform = self.with_mounts(('/', 'ext4'), (r'/mnt/team\040share', 'cifs'))
        with source, platform:
            self.assertFalse(sqlite.file_system_is_local('/mnt/team share/mage_data'))

    def test_an_unknown_file_system_keeps_the_rollback_journal(self):
        source, platform = self.with_mounts(('/', 'fuse.gcsfuse'))
        with source, platform:
            self.assertEqual(sqlite.journal_mode('/data/mage-ai.db'), 'delete')

    def test_macos_mounts_marked_local_are_local(self):
        output = (
            '/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)\n'
            '/dev/disk3s5 on /System/Volumes/Data (apfs, local, journaled, nobrowse)\n'
            '//guest@nas.example.com/team on /Volumes/team (smbfs, nodev, mounted by shop)\n'
        )
        completed = unittest.mock.Mock(stdout=output)
        with patch.object(sqlite.sys, 'platform', 'darwin'), \
                patch.object(sqlite.subprocess, 'run', return_value=completed), \
                patch.object(sqlite.os.path, 'realpath', side_effect=lambda path: path):
            self.assertTrue(sqlite.file_system_is_local('/System/Volumes/Data/Users/shop'))
            self.assertFalse(sqlite.file_system_is_local('/Volumes/team/mage_data'))

    def test_the_environment_chooses_the_mode(self):
        os.environ[sqlite.JOURNAL_MODE_ENV_VAR] = 'DELETE'
        self.assertEqual(sqlite.journal_mode(os.path.join(self.folder.name, 'a.db')), 'delete')
        os.environ[sqlite.JOURNAL_MODE_ENV_VAR] = 'nonsense'
        source, platform = self.with_mounts(('/', 'ext4'))
        with source, platform:
            self.assertEqual(sqlite.journal_mode('/data/mage-ai.db'), 'wal')


class LockedCommitTest(unittest.TestCase):
    """A writer whose commit stalls (a disk that holds writes for seconds) holds SQLite's
    exclusive lock. A read must not wait for it."""

    def test_a_read_returns_while_a_commit_holds_the_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            if not sqlite.file_system_is_local(folder):
                self.skipTest(f'{folder} is not on a local file system')
            path = os.path.join(folder, 'mage-ai.db')
            engine = db._create_engine(f'sqlite:///{path}')
            self.addCleanup(engine.dispose)
            with engine.begin() as connection:
                connection.execute(text('CREATE TABLE pipeline_run (id INTEGER PRIMARY KEY)'))
                connection.execute(text('INSERT INTO pipeline_run (id) VALUES (1)'))
            writer = sqlite3.connect(path, isolation_level=None, timeout=0)
            self.addCleanup(writer.close)
            writer.execute('BEGIN EXCLUSIVE')
            writer.execute('INSERT INTO pipeline_run (id) VALUES (2)')
            started = time.monotonic()
            with engine.connect() as connection:
                count = connection.execute(text('SELECT count(*) FROM pipeline_run')).scalar()
            self.assertEqual(count, 1)
            self.assertLess(time.monotonic() - started, 1)
            writer.execute('ROLLBACK')
            with engine.connect() as connection:
                mode = connection.execute(text('PRAGMA journal_mode')).scalar()
            self.assertEqual(mode, 'wal')


class ProjectGitignoreTest(unittest.TestCase):
    def test_a_new_project_ignores_the_database_and_its_log(self):
        template = (Path(sqlite.__file__).parents[2] / 'data_preparation' / 'templates'
                    / 'repo' / '.gitignore')
        with tempfile.TemporaryDirectory() as folder:
            subprocess.run(['git', 'init', '-q', folder], check=True)
            (Path(folder) / '.gitignore').write_text(template.read_text())
            names = ['mage-ai.db', 'mage-ai.db-wal', 'mage-ai.db-shm', 'mage-ai.db-journal']
            ignored = subprocess.run(
                ['git', 'check-ignore', *names], cwd=folder, capture_output=True, text=True,
            ).stdout.split()
        self.assertEqual(ignored, names)


class PrivateDatabaseTest(unittest.TestCase):
    """The metadata database holds session tokens and password hashes. Under umask 022 or
    002 it was readable by every account on the machine."""

    def test_a_new_database_is_its_owners_only(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'mage-ai.db')
            previous = os.umask(0o002)
            try:
                engine = db._create_engine(f'sqlite:///{path}')
                with engine.begin() as connection:
                    connection.execute(text('CREATE TABLE user (id INTEGER PRIMARY KEY)'))
                engine.dispose()
            finally:
                os.umask(previous)
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)

    def test_an_existing_database_and_its_log_are_made_private(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'mage-ai.db')
            for name in (path, f'{path}-wal'):
                with open(name, 'w'):
                    pass
                os.chmod(name, 0o644)
            sqlite.make_private(path)
            for name in (path, f'{path}-wal'):
                self.assertEqual(os.stat(name).st_mode & 0o777, 0o600)
