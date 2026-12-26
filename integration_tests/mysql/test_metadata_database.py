"""
L-236: MySQL cannot hold MageML's metadata: its migrations stopped at 42a14d6143f1 (1170,
"BLOB/TEXT column 'token' used in key specification without a key length"), and the
server, each command and `mage db copy` ended in that traceback. A MySQL server behind
MAGE_DATABASE_CONNECTION_URL, --to or --from is refused at the first connection, before a
migration, with the databases that work. MariaDB, reached through the same mysql URLs,
completes the migrations, and the docs say it works: it is checked here too.

L-238: MageML's times on MariaDB kept whole seconds (DATETIME without fractional seconds):
a copy into MariaDB and back lost the microseconds of 9 times in 19. They are DATETIME(6)
since 0.9.6, through a migration that new databases run too.
"""
import os
import subprocess
import sys

import pytest
from sqlalchemy import create_engine, text

from integration_tests.example_project import local_example

REFUSED = 'and MageML cannot keep its metadata in MySQL'
NAMED = 'Use SQLite (the default), PostgreSQL or MariaDB'


@pytest.fixture
def mysql_url(mysql_settings, mysql_database):
    s = mysql_settings
    return (f"mysql+mysqlconnector://{s['user']}:{s['password']}@{s['host']}:{s['port']}"
            f'/{mysql_database}')


@pytest.fixture
def mariadb_url(mariadb_settings, mariadb_database):
    s = mariadb_settings
    return (f"mysql+mysqlconnector://{s['user']}:{s['password']}@{s['host']}:{s['port']}"
            f'/{mariadb_database}')


PREVIOUS_HEAD = 'f880c4624026'


def migrate(url, revision='head', down=False):
    from alembic import command
    from alembic.config import Config

    import mage_ai.orchestration.db as db

    folder = os.path.dirname(db.__file__)
    config = Config(os.path.join(folder, 'alembic.ini'), attributes={'configure_logger': False})
    config.set_main_option('script_location', os.path.join(folder, 'migrations'))
    config.set_main_option('sqlalchemy.url', url.replace('%', '%%'))
    (command.downgrade if down else command.upgrade)(config, revision)


def time_columns(url):
    """Each DATETIME column of the database: its precision, nullability and default."""
    with create_engine(url).connect() as connection:
        rows = connection.execute(text(
            'SELECT TABLE_NAME, COLUMN_NAME, DATETIME_PRECISION, IS_NULLABLE, COLUMN_DEFAULT '
            'FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() '
            "AND DATA_TYPE = 'datetime' ORDER BY TABLE_NAME, COLUMN_NAME")).all()
    return {(table, column): (precision, nullable, (default or '').replace('(6)', '()'))
            for table, column, precision, nullable, default in rows}


def migrations_head():
    from alembic.script import ScriptDirectory

    import mage_ai.orchestration.db as db

    return ScriptDirectory(os.path.join(os.path.dirname(db.__file__), 'migrations')) \
        .get_current_head()


def mage(folder, *args, url=None):
    env = {k: v for k, v in os.environ.items()
           if k not in ('ENV', 'MAGE_REPO_PATH', 'MAGE_DATABASE_CONNECTION_URL')}
    env.update(MAGE_DATA_DIR=str(folder / 'data'), DISABLE_AUTO_BROWSER_OPEN='1')
    if url:
        env['MAGE_DATABASE_CONNECTION_URL'] = url
    return subprocess.run([sys.executable, *args], cwd=folder, env=env, capture_output=True,
                          text=True, timeout=300)


def test_the_metadata_database_refuses_a_mysql_server(tmp_path, mysql_url):
    found = mage(tmp_path, '-c', 'import mage_ai.orchestration.db', url=mysql_url)
    assert found.returncode != 0
    last = found.stderr.strip().splitlines()[-1]
    assert last.startswith('mage_ai.orchestration.db.UnsupportedMetadataDatabase: '
                           'MAGE_DATABASE_CONNECTION_URL names a MySQL server'), last
    assert NAMED in last


def test_a_command_and_the_server_refuse_it(tmp_path, mysql_url):
    assert mage(tmp_path, '-m', 'mage_ai.cli.launch', 'init', 'shop').returncode == 0
    for args in (['runs', 'list', 'shop'], ['start', 'shop', '--port', '1']):
        found = mage(tmp_path, '-m', 'mage_ai.cli.launch', *args, url=mysql_url)
        assert found.returncode != 0, args
        output = found.stdout + found.stderr
        assert REFUSED in output, (args, output[-3000:])
        assert '1170' not in output


def test_db_copy_refuses_it_as_the_target_and_as_the_source(tmp_path, mysql_url):
    assert mage(tmp_path, '-m', 'mage_ai.cli.launch', 'init', 'shop').returncode == 0
    for option, args in (('--to', ['--to', mysql_url]),
                         ('--from', ['--from', mysql_url, '--to',
                                     f'sqlite:///{tmp_path}/copy.db'])):
        found = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'db', 'copy', 'shop', *args)
        assert found.returncode == 1, found.stdout + found.stderr[-3000:]
        assert f'{option} names a MySQL server' in found.stderr
        assert REFUSED in found.stderr and NAMED in found.stderr


def test_mariadb_holds_the_metadata_through_a_mysql_url(tmp_path, mariadb_url):
    assert mage(tmp_path, '-m', 'mage_ai.cli.launch', 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    ran = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'run', 'shop', 'example_pipeline',
               url=mariadb_url)
    assert ran.returncode == 0, ran.stdout[-2000:] + ran.stderr[-3000:]
    listed = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'runs', 'list', 'shop', '--json',
                  url=mariadb_url)
    assert listed.returncode == 0, listed.stderr[-3000:]
    assert 'example_pipeline' in listed.stdout
    with create_engine(mariadb_url).connect() as connection:
        head = connection.execute(text('SELECT version_num FROM alembic_version')).scalar()
        runs = connection.execute(text("SELECT status FROM pipeline_run")).scalars().all()
    assert head == migrations_head()
    assert runs == ['COMPLETED']


def test_db_copy_into_mariadb_and_back(tmp_path, mariadb_url):
    assert mage(tmp_path, '-m', 'mage_ai.cli.launch', 'init', 'shop').returncode == 0
    local_example(tmp_path / 'shop')
    sqlite = f'sqlite:///{tmp_path}/source.db'
    ran = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'run', 'shop', 'example_pipeline',
               url=sqlite)
    assert ran.returncode == 0, ran.stderr[-3000:]
    into = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'db', 'copy', 'shop', '--from', sqlite,
                '--to', mariadb_url)
    assert into.returncode == 0, into.stdout + into.stderr[-3000:]
    assert 'the counts match' in into.stdout
    back = f'sqlite:///{tmp_path}/back.db'
    out = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'db', 'copy', 'shop', '--from', mariadb_url,
               '--to', back)
    assert out.returncode == 0, out.stdout + out.stderr[-3000:]
    assert 'pipeline_run: 1 rows' in out.stdout

    def block_run_times(url):
        with create_engine(url).connect() as connection:
            return connection.execute(text(
                'SELECT id, queued_at, started_at, completed_at FROM block_run ORDER BY id'
            )).all()

    source = block_run_times(sqlite)
    assert any(time and not time.endswith('.000000') and '.' in time
               for row in source for time in row[1:4]), source
    assert block_run_times(back) == source


def test_a_database_made_now_keeps_microseconds(mariadb_url):
    migrate(mariadb_url)
    assert {precision for precision, _, _ in time_columns(mariadb_url).values()} == {6}


def test_an_upgrade_gives_every_time_microseconds_and_keeps_the_rest(mariadb_url):
    migrate(mariadb_url, PREVIOUS_HEAD)
    with create_engine(mariadb_url).begin() as connection:
        connection.execute(text("INSERT INTO tag (name) VALUES ('before')"))
        before = connection.execute(text("SELECT id, created_at FROM tag")).all()
    old = time_columns(mariadb_url)
    assert {precision for precision, _, _ in old.values()} == {0}
    assert len(old) == 58

    migrate(mariadb_url)
    new = time_columns(mariadb_url)
    assert {precision for precision, _, _ in new.values()} == {6}
    # Tables later migrations add (project_location, L-285) have times of their own.
    assert {key: rest for key, (_, *rest) in new.items() if key in old} == \
        {key: rest for key, (_, *rest) in old.items()}
    with create_engine(mariadb_url).begin() as connection:
        assert connection.execute(text("SELECT id, created_at FROM tag")).all() == before
        connection.execute(text(
            "UPDATE tag SET updated_at = '2026-12-19 13:21:16.219427' WHERE name = 'before'"))
        kept = connection.execute(text("SELECT updated_at FROM tag")).scalar()
        connection.execute(text("INSERT INTO tag (name) VALUES ('after')"))
        created = connection.execute(text(
            "SELECT created_at FROM tag WHERE name = 'after'")).scalar()
    assert kept.microsecond == 219427
    assert created is not None

    migrate(mariadb_url, PREVIOUS_HEAD, down=True)
    assert {precision for precision, _, _ in time_columns(mariadb_url).values()} == {0}


def test_a_server_off_utc_gives_runs_utc_created_at(tmp_path, mariadb_settings, mariadb_url):
    """L-272: created_at was the server's now(), local time on a MariaDB set to another
    zone, while started_at is MageML's UTC: six hours apart in Chicago."""
    from datetime import timedelta

    import mysql.connector

    root = mysql.connector.connect(**mariadb_settings)
    with root.cursor() as cursor:
        cursor.execute('SELECT @@GLOBAL.time_zone')
        (zone,) = cursor.fetchone()
        cursor.execute("SET GLOBAL time_zone = '-06:00'")
    try:
        assert mage(tmp_path, '-m', 'mage_ai.cli.launch', 'init', 'shop').returncode == 0
        local_example(tmp_path / 'shop')
        ran = mage(tmp_path, '-m', 'mage_ai.cli.launch', 'run', 'shop', 'example_pipeline',
                   url=mariadb_url)
        assert ran.returncode == 0, ran.stderr[-3000:]
        with create_engine(mariadb_url).connect() as connection:
            created, started = connection.execute(text(
                'SELECT created_at, started_at FROM pipeline_run')).one()
        assert abs(started - created) < timedelta(minutes=5), (created, started)
    finally:
        with root.cursor() as cursor:
            cursor.execute(f"SET GLOBAL time_zone = '{zone}'")
        root.close()
