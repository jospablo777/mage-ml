"""
An upgrade of a MariaDB metadata database stopped partway (Ctrl+C, the OOM killer, a
container stop) and the next start. MariaDB commits each schema change at once while Alembic
stamps a revision after its statements, so a start killed in between left a column added
under the old revision and every later start failed with "Duplicate column name
'completed_at'" (L-292; SQLite had it as L-051). Upgrades on MariaDB now resume, skipping
the changes already made (resumable_ddl.py). Killed after the Nth schema change, for several
N across the whole upgrade, the next start upgrades to the head and the schema is the one a
clean upgrade makes.
"""
import os
import subprocess
import sys
import textwrap
import uuid

import pytest
from sqlalchemy import create_engine, inspect

from mage_ai.tests.orchestration.db.test_migration_interrupted import CURRENT, UPGRADE

# Dies right after the Nth schema change of the upgrade, before anything else runs.
KILLED_AT = textwrap.dedent('''
    import os, sys
    from alembic.ddl.impl import DefaultImpl

    limit = int(sys.argv[2])
    count = [0]

    def dying(name):
        real = getattr(DefaultImpl, name)

        def change(self, *args, **kwargs):
            result = real(self, *args, **kwargs)
            count[0] += 1
            if count[0] >= limit:
                os._exit(9)
            return result
        return change

    for name in ('add_column', 'drop_column', 'create_table', 'drop_table', 'create_index',
                 'drop_index', 'add_constraint', 'drop_constraint', 'alter_column'):
        setattr(DefaultImpl, name, dying(name))
    from mage_ai.orchestration.db.database_manager import database_manager
    database_manager.run_migrations()
''')


# Unique per process: pytest's workers each build the module's databases, and one
# worker dropped (WITH FORCE) the database another was upgrading.
RUN = uuid.uuid4().hex[:8]

def run_python(code, url, folder, *args):
    env = {k: v for k, v in os.environ.items() if k not in ('ENV', 'PYTEST_XDIST_WORKER')}
    env['MAGE_DATABASE_CONNECTION_URL'] = url
    return subprocess.run([sys.executable, '-c', code, url, *args], env=env, cwd=folder,
                          capture_output=True, text=True, timeout=900)


def schema(url):
    """Tables with their columns (name, type, nullable) and index names."""
    with create_engine(url).connect() as connection:
        inspector = inspect(connection)
        return {
            table: (
                sorted((c['name'], str(c['type']), c['nullable'])
                       for c in inspector.get_columns(table)),
                sorted(i['name'] for i in inspector.get_indexes(table)),
            )
            for table in sorted(inspector.get_table_names())
        }


def database(settings, name):
    import mysql.connector

    connection = mysql.connector.connect(user=settings['user'], password=settings['password'],
                                         host=settings['host'], port=settings['port'])
    cursor = connection.cursor()
    cursor.execute(f'DROP DATABASE IF EXISTS `{name}`')
    cursor.execute(f'CREATE DATABASE `{name}`')
    connection.close()
    s = settings
    return f"mysql+mysqlconnector://{s['user']}:{s['password']}@{s['host']}:{s['port']}/{name}"


@pytest.fixture(scope='module')
def clean_schema(mariadb_settings, tmp_path_factory):
    url = database(mariadb_settings, f'mage_killed_upgrade_clean_{RUN}')
    upgrade = run_python(UPGRADE, url, tmp_path_factory.mktemp('clean'))
    assert upgrade.returncode == 0, upgrade.stderr[-2000:]
    return schema(url)


@pytest.mark.parametrize('killed_after', [1, 2, 7, 25, 60, 80])
def test_an_upgrade_killed_after_a_schema_change_resumes_on_mariadb(
    mariadb_settings, clean_schema, tmp_path, killed_after,
):
    url = database(mariadb_settings, f'mage_killed_upgrade_{killed_after}_{RUN}')
    killed = run_python(KILLED_AT, url, tmp_path, str(killed_after))
    # CI allows no skipped test: a kill point past the upgrade's last change fails here.
    assert killed.returncode != 0, f'The upgrade has fewer than {killed_after} schema changes.'
    assert killed.returncode == 9, killed.stderr[-2000:]

    upgrade = run_python(UPGRADE, url, tmp_path)
    assert upgrade.returncode == 0, upgrade.stderr[-3000:]
    current = run_python(CURRENT, url, tmp_path)
    assert current.stdout.startswith('True'), current.stdout + current.stderr[-2000:]
    assert schema(url) == clean_schema
