"""
I-1089: `mage db copy` from SQLite into SQL Server as MageML's database: ids go in through
IDENTITY_INSERT, and new rows get new ids after the copy.

SQL Server only: CI runs it in the SQL Server step and deselects it on Babelfish, which is
not supported as MageML's own database.
"""
import uuid

import pytest

from integration_tests.example_project import local_example
from integration_tests.postgres.test_db_copy import mage


@pytest.fixture
def empty_database(mssql_settings):
    import pymssql

    s = mssql_settings
    connection = pymssql.connect(server=s['host'], port=str(s['port']), user=s['user'],
                                 password=s['password'], database=s['database'], autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute('SELECT @@VERSION')
        if 'Babelfish' in cursor.fetchone()[0]:
            connection.close()
            pytest.skip("MageML's database on SQL Server is tested on Microsoft's engine")
        name = f'mage_copy_{uuid.uuid4().hex[:8]}'
        cursor.execute(f'CREATE DATABASE {name}')
    yield f"mssql+pymssql://{s['user']}:{s['password']}@{s['host']}:{s['port']}/{name}"
    with connection.cursor() as cursor:
        cursor.execute(f'ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE')
        cursor.execute(f'DROP DATABASE {name}')
    connection.close()


def test_a_project_moves_from_sqlite_to_sql_server(tmp_path, empty_database):
    from sqlalchemy import create_engine, text

    sqlite = f'sqlite:///{tmp_path / "mage.db"}'
    assert mage(tmp_path, sqlite, 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    ran = mage(tmp_path, sqlite, 'run', 'shop', 'example_pipeline')
    assert ran.returncode == 0, ran.stdout + ran.stderr

    copied = mage(tmp_path, sqlite, 'db', 'copy', 'shop', '--to', empty_database)
    assert copied.returncode == 0, copied.stdout + copied.stderr
    assert 'the counts match' in copied.stdout

    again = mage(tmp_path, empty_database, 'run', 'shop', 'example_pipeline')
    assert again.returncode == 0, again.stdout + again.stderr
    with create_engine(empty_database).connect() as connection:
        ids = connection.execute(text('SELECT id FROM pipeline_run ORDER BY id')).scalars().all()
    assert ids == [1, 2], again.stdout[-2000:]
