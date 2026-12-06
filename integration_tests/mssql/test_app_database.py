"""
SQL Server as MageML's own database (MAGE_DATABASE_CONNECTION_URL=mssql+pymssql://...): a new
install could not finish its migrations (an index on a column made VARCHAR(max), error 5074),
a block run that failed upstream or on its condition could not be saved (the status column
was 9 characters), and a downgrade failed on a column's default constraint (I-903).

SQL Server only: CI runs it in the SQL Server step and deselects it on Babelfish, whose
skip would fail the no-skips check.
"""
import uuid

import pytest

from mage_ai.tests.orchestration.db.migration_fixtures import (
    alembic_config,
    differences_at_head,
    save_long_statuses,
    step_every_migration,
)


@pytest.fixture
def database(mssql_settings):
    import pymssql

    s = mssql_settings
    connection = pymssql.connect(server=s['host'], port=str(s['port']), user=s['user'],
                                 password=s['password'], database=s['database'], autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute('SELECT @@VERSION')
        if 'Babelfish' in cursor.fetchone()[0]:
            connection.close()
            pytest.skip("MageML's database on SQL Server is tested on Microsoft's engine")
        name = f'mage_app_{uuid.uuid4().hex[:8]}'
        cursor.execute(f'CREATE DATABASE {name}')
    yield f"mssql+pymssql://{s['user']}:{s['password']}@{s['host']}:{s['port']}/{name}"
    with connection.cursor() as cursor:
        cursor.execute(f'ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE')
        cursor.execute(f'DROP DATABASE {name}')
    connection.close()


def test_a_new_database_migrates_and_saves_every_status(database):
    assert differences_at_head(database) == []
    save_long_statuses(database)


def test_every_migration_steps_down_and_up(database):
    step_every_migration(alembic_config(database))
