"""
L-236: MySQL cannot hold MageML's metadata: its migrations stopped at 42a14d6143f1 (1170,
"BLOB/TEXT column 'token' used in key specification without a key length"), and the
server, each command and `mage db copy` ended in that traceback. A MySQL server behind
MAGE_DATABASE_CONNECTION_URL, --to or --from is refused at the first connection, before a
migration, with the databases that work. MariaDB, reached through the same mysql URLs,
completes the migrations, and the docs say it works: it is checked here too.
"""
import os
import subprocess
import sys

import pytest
from sqlalchemy import create_engine, text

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
