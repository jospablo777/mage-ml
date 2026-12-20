"""
An upgrade of a PostgreSQL metadata database stopped partway: PostgreSQL's schema changes are
transactional and Alembic runs the upgrade in one transaction, so the stop rolls it back and
the next start upgrades from where the database was (checked beside MariaDB's L-292).
"""
import uuid

import psycopg2
import pytest

from integration_tests.mysql.test_migration_killed import KILLED_AT, run_python, schema
from mage_ai.tests.orchestration.db.test_migration_interrupted import CURRENT, UPGRADE

# Unique per process: pytest's workers each build the module's databases, and one
# worker dropped (WITH FORCE) the database another was upgrading.
RUN = uuid.uuid4().hex[:8]

def database(settings, name):
    connection = psycopg2.connect(**settings)
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        cursor.execute(f'CREATE DATABASE "{name}"')
    connection.close()
    s = settings
    return (f"postgresql+psycopg2://{s['user']}:{s['password']}@{s['host']}:{s['port']}"
            f'/{name}')


@pytest.fixture(scope='module')
def clean_schema(postgres_settings, tmp_path_factory):
    url = database(postgres_settings, f'mage_killed_upgrade_clean_{RUN}')
    upgrade = run_python(UPGRADE, url, tmp_path_factory.mktemp('clean'))
    assert upgrade.returncode == 0, upgrade.stderr[-2000:]
    return schema(url)


@pytest.mark.parametrize('killed_after', [1, 7, 25, 60])
def test_an_upgrade_killed_after_a_schema_change_resumes_on_postgres(
    postgres_settings, clean_schema, tmp_path, killed_after,
):
    url = database(postgres_settings, f'mage_killed_upgrade_{killed_after}_{RUN}')
    killed = run_python(KILLED_AT, url, tmp_path, str(killed_after))
    # CI allows no skipped test: a kill point past the upgrade's last change fails here.
    assert killed.returncode != 0, f'The upgrade has fewer than {killed_after} schema changes.'
    assert killed.returncode == 9, killed.stderr[-2000:]

    upgrade = run_python(UPGRADE, url, tmp_path)
    assert upgrade.returncode == 0, upgrade.stderr[-3000:]
    current = run_python(CURRENT, url, tmp_path)
    assert current.stdout.startswith('True'), current.stdout + current.stderr[-2000:]
    assert schema(url) == clean_schema
