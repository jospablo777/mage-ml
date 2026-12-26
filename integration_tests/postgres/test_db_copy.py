"""
I-1089: nothing moved MageML's metadata from SQLite to PostgreSQL; a project that outgrew
SQLite started PostgreSQL empty (triggers again, secrets set again, run history left
behind). `mage db copy <project> --to <url>` copies every table, with its ids, and checks
the counts; the copied secrets still read, and new rows get new ids.
"""
import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, text

from integration_tests.example_project import local_example


@pytest.fixture
def empty_database(postgres_settings):
    s = postgres_settings
    server = f"postgresql://{s['user']}:{s['password']}@{s['host']}:{s['port']}"
    name = f'mage_copy_{uuid.uuid4().hex[:8]}'
    admin = create_engine(f'{server}/postgres', isolation_level='AUTOCOMMIT')
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE {name}'))
    yield f'postgresql+psycopg2://{s["user"]}:{s["password"]}@{s["host"]}:{s["port"]}/{name}'
    with admin.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS {name} WITH (FORCE)'))
    admin.dispose()


def mage(folder, url, *args, stdin=None):
    env = dict(os.environ, MAGE_DATA_DIR=str(folder / 'data'), MAGE_DATABASE_CONNECTION_URL=url,
               DISABLE_AUTO_BROWSER_OPEN='1', JWT_SECRET='copy-test')
    env.pop('MAGE_REPO_PATH', None)
    # ENV=test_mage (the integration tests' own setting) makes MageML use a test SQLite file
    # whatever the URL says.
    env.pop('ENV', None)
    return subprocess.run([sys.executable, '-m', 'mage_ai.cli.launch', *args], cwd=folder,
                          env=env, capture_output=True, text=True, input=stdin, timeout=600)


def test_a_project_moves_from_sqlite_to_postgres(tmp_path, empty_database):
    sqlite = f'sqlite:///{tmp_path / "mage.db"}'
    assert mage(tmp_path, sqlite, 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    ran = mage(tmp_path, sqlite, 'run', 'shop', 'example_pipeline')
    assert ran.returncode == 0, ran.stdout + ran.stderr
    secret = mage(tmp_path, sqlite, 'secrets', 'set', 'shop', 'token', stdin='s3cr3t\n')
    assert secret.returncode == 0, secret.stdout + secret.stderr

    copied = mage(tmp_path, sqlite, 'db', 'copy', 'shop', '--to', empty_database)
    assert copied.returncode == 0, copied.stdout + copied.stderr
    assert 'the counts match' in copied.stdout
    assert 'pipeline_run: 1 rows' in copied.stdout

    # The run, its trigger and the secret are there, read through MageML.
    runs = mage(tmp_path, empty_database, 'runs', 'list', 'shop', '--json')
    assert runs.returncode == 0, runs.stdout + runs.stderr
    assert 'example_pipeline' in runs.stdout
    listed = mage(tmp_path, empty_database, 'secrets', 'list', 'shop')
    assert 'token' in listed.stdout, listed.stdout + listed.stderr

    # A new run gets a new id: the sequences are past the copied ones.
    again = mage(tmp_path, empty_database, 'run', 'shop', 'example_pipeline')
    assert again.returncode == 0, again.stdout + again.stderr
    with create_engine(empty_database).connect() as connection:
        ids = connection.execute(text('SELECT id FROM pipeline_run ORDER BY id')).scalars().all()
    assert ids == [1, 2], again.stdout[-2000:]

    # A second copy never merges into rows that are there.
    refused = mage(tmp_path, sqlite, 'db', 'copy', 'shop', '--to', empty_database)
    assert refused.returncode == 1
    assert 'has rows already' in refused.stderr


def test_times_keep_their_instant_on_a_server_in_another_time_zone(tmp_path, empty_database):
    """L-235: the copy's connections took the server's time zone, MageML's take UTC. On a
    server set to America/Chicago every copied time moved by six hours (a run's
    execution_date too, which the scheduler compares with the trigger's occurrences)."""
    admin = create_engine(empty_database, isolation_level='AUTOCOMMIT')
    with admin.connect() as connection:
        name = connection.execute(text('SELECT current_database()')).scalar()
        connection.execute(text(f"ALTER DATABASE {name} SET timezone TO 'America/Chicago'"))
    admin.dispose()
    sqlite = f'sqlite:///{tmp_path / "mage.db"}'
    assert mage(tmp_path, sqlite, 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    ran = mage(tmp_path, sqlite, 'run', 'shop', 'example_pipeline')
    assert ran.returncode == 0, ran.stdout + ran.stderr

    copied = mage(tmp_path, sqlite, 'db', 'copy', 'shop', '--to', empty_database)
    assert copied.returncode == 0, copied.stdout + copied.stderr
    back = f'sqlite:///{tmp_path / "back.db"}'
    returned = mage(tmp_path, sqlite, 'db', 'copy', 'shop', '--from', empty_database,
                    '--to', back)
    assert returned.returncode == 0, returned.stdout + returned.stderr

    query = text('SELECT execution_date, created_at FROM pipeline_run ORDER BY id')
    with create_engine(sqlite).connect() as connection:
        source = [times(row) for row in connection.execute(query)]
    utc = create_engine(empty_database, connect_args=dict(options='-c timezone=utc'))
    with utc.connect() as connection:
        target = [times(row) for row in connection.execute(query)]
    utc.dispose()
    with create_engine(back).connect() as connection:
        returned_rows = [times(row) for row in connection.execute(query)]
    assert len(source) == 1
    assert target == source
    assert returned_rows == source


def times(row):
    """A row's times as naive UTC datetimes: SQLite keeps text, PostgreSQL aware values."""
    found = []
    for value in row:
        value = datetime.fromisoformat(value) if isinstance(value, str) else value
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        found.append(value)
    return tuple(found)


def test_a_run_on_a_server_in_another_time_zone_has_utc_times(tmp_path, empty_database):
    """L-253, L-261, L-272 on PostgreSQL: on a server set to America/Chicago, a run's
    created_at (the database's default before), started_at and execution_date are one
    instant apart at most minutes, read back in UTC."""
    from datetime import timedelta

    admin = create_engine(empty_database, isolation_level='AUTOCOMMIT')
    with admin.connect() as connection:
        name = connection.execute(text('SELECT current_database()')).scalar()
        connection.execute(text(f"ALTER DATABASE {name} SET timezone TO 'America/Chicago'"))
    admin.dispose()
    assert mage(tmp_path, empty_database, 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    ran = mage(tmp_path, empty_database, 'run', 'shop', 'example_pipeline')
    assert ran.returncode == 0, ran.stdout + ran.stderr

    engine = create_engine(empty_database)
    with engine.connect() as connection:
        created, started, executed = times(connection.execute(text(
            'SELECT created_at, started_at, execution_date FROM pipeline_run')).one())
    engine.dispose()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    for value in (created, started, executed):
        assert abs(now - value) < timedelta(minutes=10), (created, started, executed, now)
