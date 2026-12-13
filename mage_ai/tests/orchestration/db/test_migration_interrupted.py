"""
An upgrade of the SQLite metadata database stopped partway leaves the database as it was.
SQLite's migrations ran as non-transactional DDL: each statement was committed as it ran and
the revision was stamped after it, so `mage start` killed (Ctrl+C, the OOM killer, a
container stop) between a migration's statements and its stamp left a column added under the
old revision, and every later start failed with "duplicate column name" (Linux campaign,
L-051: a killed run left four test databases that failed every later integration run).
"""
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

# The process stops right after the first column a migration adds, before its stamp.
KILLED_UPGRADE = textwrap.dedent('''
    import os
    from alembic.ddl.impl import DefaultImpl

    real = DefaultImpl.add_column

    def add_column_then_die(self, *args, **kwargs):
        real(self, *args, **kwargs)
        os._exit(9)

    DefaultImpl.add_column = add_column_then_die
    from mage_ai.orchestration.db.database_manager import database_manager
    database_manager.run_migrations()
''')

UPGRADE = textwrap.dedent('''
    from mage_ai.orchestration.db.database_manager import database_manager
    database_manager.run_migrations()
''')

OLD = textwrap.dedent('''
    import sys
    from alembic import command
    from mage_ai.tests.orchestration.db.migration_fixtures import alembic_config
    command.upgrade(alembic_config(sys.argv[1]), '52ab80005742')
''')

CURRENT = textwrap.dedent('''
    import sys
    from alembic.runtime.migration import MigrationContext
    from alembic.script import ScriptDirectory
    from sqlalchemy import create_engine
    from mage_ai.tests.orchestration.db.migration_fixtures import alembic_config
    with create_engine(sys.argv[1]).connect() as connection:
        current = MigrationContext.configure(connection).get_current_revision()
    head = ScriptDirectory.from_config(alembic_config(sys.argv[1])).get_current_head()
    print(current == head, current)
''')


class InterruptedMigrationTest(unittest.TestCase):
    def run_python(self, code: str, url: str) -> subprocess.CompletedProcess:
        env = {k: v for k, v in os.environ.items() if k not in ('ENV', 'PYTEST_XDIST_WORKER')}
        env['MAGE_DATABASE_CONNECTION_URL'] = url
        return subprocess.run([sys.executable, '-c', code, url], env=env, cwd=self.folder,
                              capture_output=True, text=True, timeout=600)

    def test_a_killed_upgrade_leaves_a_database_the_next_start_upgrades(self):
        with tempfile.TemporaryDirectory() as folder:
            self.folder = folder
            url = f'sqlite:///{os.path.join(folder, "mage-ai.db")}'
            self.assertEqual(self.run_python(OLD, url).returncode, 0)

            killed = self.run_python(KILLED_UPGRADE, url)
            self.assertEqual(killed.returncode, 9, killed.stderr[-2000:])

            upgrade = self.run_python(UPGRADE, url)
            self.assertEqual(upgrade.returncode, 0, upgrade.stderr[-2000:])
            current = self.run_python(CURRENT, url)
            self.assertTrue(current.stdout.startswith('True'), current.stdout + current.stderr)
