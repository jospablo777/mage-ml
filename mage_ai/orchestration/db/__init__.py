import contextlib
import logging
import os
import re
import threading
from functools import wraps
from typing import Optional
from urllib.parse import parse_qs, quote_plus, urlparse

import sqlalchemy
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import scoped_session, sessionmaker

from mage_ai.orchestration.constants import DATABASE_CONNECTION_URL_ENV_VAR
from mage_ai.orchestration.db.cache import CachingQuery, SessionWithCaching
from mage_ai.orchestration.db.setup import get_postgres_connection_url
from mage_ai.orchestration.db.sqlite import (
    journal_mode,
    make_private,
    set_journal_mode,
)
from mage_ai.orchestration.db.utils import get_user_info_from_db_connection_url
from mage_ai.settings import OTEL_EXPORTER_OTLP_ENDPOINT
from mage_ai.settings.repo import get_variables_dir
from mage_ai.shared.environments import is_debug, is_test_mage

DB_RETRY_COUNT = 2
# Each pytest-xdist worker gets its own file, so parallel runs do not share migrations.
# Absolute, as the dev database below: blocks run in the project folder (I-1061), and a
# relative SQLite path opened another, empty database after the run changed folder.
# MAGE_TEST_DB names a run's own file: unit and integration tests started from the same
# folder shared test.db, and one run's setup emptied the other's database.
TEST_DB = os.path.abspath(
    os.getenv('MAGE_TEST_DB') or f"test{os.getenv('PYTEST_XDIST_WORKER', '')}.db"
)

db_connection_url = os.getenv(DATABASE_CONNECTION_URL_ENV_VAR)
db_kwargs = dict(
    connect_args={},
    # A failed query's error showed its bound values (session tokens, emails) in the editor
    # and the logs.
    hide_parameters=True,
    pool_pre_ping=True,
)

# Only import if OpenTelemetry is enabled
if OTEL_EXPORTER_OTLP_ENDPOINT:
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

if is_test_mage():
    db_connection_url = f'sqlite:///{TEST_DB}'
elif not db_connection_url:
    pg_db_connection_url = get_postgres_connection_url()

    if pg_db_connection_url:
        db_connection_url = pg_db_connection_url
    else:
        if is_test_mage():
            db_connection_url = f'sqlite:///{TEST_DB}'
        elif os.path.exists(os.path.join('mage_ai', 'orchestration', 'db')):
            # For local dev environment
            db_connection_url = (
                f"sqlite:///{os.path.abspath('mage_ai/orchestration/db/mage-ai.db')}"
            )
        elif os.path.exists('mage-ai.db'):
            # For backward compatiblility
            db_connection_url = f'sqlite:///{get_variables_dir()}/mage-ai.db'
        else:
            # For new projects, create mage-ai.db in variables dir
            db_connection_url = f'sqlite:///{get_variables_dir()}/mage-ai.db'

# A PostgreSQL server that stops answering (a failover, a dropped network) left the
# scheduler and the server's requests waiting on their sockets for libpq's defaults, about
# 2 h 11 min on Linux. Probes after 30 s without traffic, every 10 s, three missed: about a
# minute. A live server answers them during a long query. libpq's parameters, so for the
# drivers on libpq only; a value in the URL's query wins.
POSTGRES_KEEPALIVES = dict(keepalives=1, keepalives_idle=30, keepalives_interval=10,
                           keepalives_count=3)
LIBPQ_DRIVERS = ('psycopg2', 'psycopg')


def url_is_postgres(url: str) -> bool:
    try:
        return urlparse(url).scheme.split('+')[0] in ('postgresql', 'postgres')
    except ValueError:
        return False


def url_options(url: str) -> Optional[str]:
    """
    The `options` of a URL's query (libpq's `-c name=value` settings), with `%%` read as `%`:
    the docs once wrote them so, as alembic's config file needs.
    """
    try:
        query = urlparse(url).query
    except ValueError:
        return None
    values = parse_qs(query.replace('%%', '%')).get('options')
    return ' '.join(values) if values else None


def connect_args_for(url: str) -> dict:
    """The connection arguments of the metadata database at url."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import ArgumentError

    try:
        parsed = make_url(url)
    except (ArgumentError, ValueError):
        # A password with characters the URL needs quoted; the engine is made again with
        # it quoted below. Without keepalives, as before.
        return dict(options='-c timezone=utc') if url.startswith('postgresql') else {}
    backend = parsed.get_backend_name()
    if backend == 'sqlite':
        return dict(check_same_thread=False)
    if backend != 'postgresql':
        return {}
    # The URL's options first: connect_args replace the URL's, and its search_path or
    # statement_timeout were lost. UTC last, so it wins.
    given = url_options(url)
    found = dict(options=f'{given} -c timezone=utc' if given else '-c timezone=utc')
    if (parsed.get_driver_name() or 'psycopg2') in LIBPQ_DRIVERS:
        found.update((key, value) for key, value in POSTGRES_KEEPALIVES.items()
                     if key not in parsed.query)
    return found


db_kwargs['connect_args'] = connect_args_for(db_connection_url)
if db_connection_url.startswith('postgresql'):
    db_kwargs['pool_size'] = 50


def metadata_database_exists() -> bool:
    """
    False when the metadata database is a SQLite file that nobody made yet. Connecting makes
    the file, so commands that only read a project ask this first.
    """
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import ArgumentError

    try:
        parsed = make_url(db_connection_url)
    except (ArgumentError, ValueError):
        return True
    if parsed.get_backend_name() != 'sqlite' or parsed.database in (None, '', ':memory:'):
        return True
    return os.path.exists(parsed.database)


# The extra that installs each driver, by its top-level module: an extra installs one
# driver, and a database has several (mysql+pymysql is not mage-ml[mysql]'s driver).
DRIVER_EXTRAS = dict(mysql='mysql', psycopg2='postgres', pymssql='mssql', pyodbc='mssql-odbc')


class MissingDatabaseDriver(ModuleNotFoundError):
    """The metadata database's driver is not installed."""


def missing_driver_message(url: str, module: str,
                           setting: str = 'MAGE_DATABASE_CONNECTION_URL') -> str:
    backend = url.split(':', 1)[0].split('+', 1)[0]
    extra = DRIVER_EXTRAS.get(module.split('.', 1)[0])
    install = f'install mage-ml[{extra}]' if extra else f'install {module}'
    return (f'{setting} is a {backend} URL, and its driver ({module}) is not installed: '
            f'{install}.')


# MySQL cannot hold the metadata: its migrations stop at 42a14d6143f1 (a TEXT token under a
# unique index, error 1170), and have since April 2024. MariaDB, reached through the same
# mysql URLs, indexes long TEXT by hash and completes them (11.8): the server decides (L-236).
class UnsupportedMetadataDatabase(RuntimeError):
    """The metadata database is one MageML cannot keep its tables in."""


def mysql_server_message(version: str,
                         setting: str = 'MAGE_DATABASE_CONNECTION_URL') -> Optional[str]:
    """Why a server of a mysql URL cannot hold the metadata, or None when it can."""
    if 'mariadb' in (version or '').lower():
        return None
    return (f'{setting} names a MySQL server ({version}), and MageML cannot keep its '
            'metadata in MySQL: its schema migrations do not complete there. Use SQLite '
            '(the default), PostgreSQL or MariaDB; SQL Server works but is not officially '
            'supported.')


def refuse_mysql_server(engine, setting: str = 'MAGE_DATABASE_CONNECTION_URL') -> None:
    """Makes each new connection of a mysql engine check its server: MySQL is refused."""
    if engine.url.get_backend_name() != 'mysql':
        return

    def check(dbapi_connection, _record) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute('SELECT VERSION()')
            version = str(cursor.fetchone()[0])
        finally:
            cursor.close()
        message = mysql_server_message(version, setting)
        if message:
            raise UnsupportedMetadataDatabase(message)

    event.listen(engine, 'connect', check)


def _make_file_at_first_connection(created, database: str) -> None:
    """
    Makes SQLite's file, private to its owner, when something first connects. It was made
    when this module was imported, so commands that only read a project, such as
    `mage service check`, left an empty database in the data folder.
    """
    made = []

    def make(*_args) -> None:
        if not made:
            make_private(database)
            made.append(True)

    event.listen(created, 'do_connect', make)


def _create_engine(url: str):
    try:
        created = create_engine(url, **db_kwargs)
    except ModuleNotFoundError as error:
        # The import error alone ended a long traceback that did not say what to install.
        raise MissingDatabaseDriver(
            missing_driver_message(url, error.name or str(error)), name=error.name,
        ) from error
    refuse_mysql_server(created)
    database = created.url.database
    if created.url.get_backend_name() == 'sqlite' and database not in (None, '', ':memory:'):
        _make_file_at_first_connection(created, database)
        mode = journal_mode(database)
        event.listen(created, 'connect',
                     lambda connection, _record: set_journal_mode(connection, mode))
    return created


try:
    # if OpenTelemetry is enabled, instrument SQLAlchemy
    if os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT'):
        SQLAlchemyInstrumentor().instrument(enable_commenter=True, commenter_options={})

    engine = _create_engine(db_connection_url)
    if engine.url.get_backend_name() != 'sqlite':
        # Finds a password that has to be quoted in the URL.
        engine.connect()
except SQLAlchemyError:
    engine.dispose()
    username, password = get_user_info_from_db_connection_url(db_connection_url)
    if password:
        db_connection_url = db_connection_url.replace(
            password,
            quote_plus(password),
        )
        engine = _create_engine(db_connection_url)




def _forget_inherited_connections() -> None:
    # A forked process (a job from the forkserver, or a fork of a process that already
    # queried) shares its parent's pooled connections, and two processes on one
    # connection lose writes. The child opens its own; the parent keeps its.
    engine.dispose(close=False)


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_forget_inherited_connections)


session_factory = sessionmaker(
    class_=SessionWithCaching,
    bind=engine,
    query_cls=CachingQuery,
)


class DBConnection:
    def __init__(self):
        self.session = None

    def start_session(self, force: bool = False):
        if self.session is not None and self.session.is_active and not force:
            return
        self.session = scoped_session(session_factory)

    def close_session(self):
        self.session.close()
        self.session = None

    def start_cache(self):
        if hasattr(self.session.registry.registry, 'value'):
            if hasattr(self.session.registry.registry.value, 'start_cache'):
                self.session.registry.registry.value.start_cache()

    def stop_cache(self):
        if hasattr(self.session.registry.registry, 'value'):
            if hasattr(self.session.registry.registry.value, 'stop_cache'):
                self.session.registry.registry.value.stop_cache()

    def cache(self):
        """The cache of the API operation being answered (start_cache), or None."""
        if self.session is None or not hasattr(self.session.registry.registry, 'value'):
            return None
        session = self.session.registry.registry.value
        return session.cache() if hasattr(session, 'cache') else None


def get_postgresql_schema(url):
    """The schema a PostgreSQL URL's `options` name: `-c search_path=x`, `-csearch_path=x`
    (SQLAlchemy's docs' form, which was not found) or `--search_path=x`."""
    if not url_is_postgres(url):
        return None
    found = re.search(r'(?:-c\s*|--)search_path=(\S+)', url_options(url) or '')
    return found.group(1) if found else None


db_connection = DBConnection()


def set_db_schema():
    if db_connection_url.startswith('postgresql'):
        db_schema = get_postgresql_schema(db_connection_url)
        if db_schema:
            db_connection.start_session()
            db_connection.session.execute(text(f'CREATE SCHEMA IF NOT EXISTS {db_schema};'))
            # Get the current database name from the query fetchall() result
            # e.g., [('test_database',)]
            db_current = db_connection.session.execute(
                text('SELECT current_database()')
            ).fetchall()[0][0]
            username, _ = get_user_info_from_db_connection_url(db_connection_url)
            if username:
                db_connection.session.execute(
                    text(f'ALTER ROLE {username} IN DATABASE '
                         f'{db_current} SET search_path TO {db_schema}')
                )
                db_connection.session.commit()
                db_connection.close_session()
                print(
                    f'Set the default PostgreSQL schema for role {username} ',
                    f'in database {db_current} to {db_schema}',
                )


_keeping_state = threading.local()


@contextlib.contextmanager
def commits_keep_loaded_state():
    """
    Within it, a commit leaves the session's objects as they are: each commit expired every
    object, and the next attribute read loaded it again, a round trip each. A scheduler
    pass on PostgreSQL made about 45 statements a run, two thirds of them such reloads.
    Code inside reads fresh state where another process may have changed it, by asking for
    it (a query, session.refresh); on leaving, every object is expired, as a commit did, so
    what comes after reads the database as before. Nested uses act as one.
    """
    depth = getattr(_keeping_state, 'depth', 0)
    session = db_connection.session() if db_connection.session is not None else None
    if session is None or depth:
        _keeping_state.depth = depth + 1
        try:
            yield
        finally:
            _keeping_state.depth = depth
        return
    previous = session.expire_on_commit
    session.expire_on_commit = False
    _keeping_state.depth = 1
    try:
        yield
    finally:
        _keeping_state.depth = 0
        session.expire_on_commit = previous
        session.expire_all()


def keeps_loaded_state(func):
    """func run within commits_keep_loaded_state."""
    @wraps(func)
    def wrapped(*args, **kwargs):
        with commits_keep_loaded_state():
            return func(*args, **kwargs)
    return wrapped


def end_transaction() -> None:
    """
    Commits the session's open transaction, if any, before long work such as running a
    block, so the connection does not sit idle in a transaction holding locks.
    """
    session = db_connection.session
    if session is not None and session().in_transaction():
        session.commit()


def _retried(error: BaseException) -> bool:
    """
    The errors safe_db_query tries again. With mysql-connector-python (mage-ml[mysql]) a
    dropped or refused connection is a DatabaseError, not an OperationalError, and was raised
    at once (L-286): those pass by patience.unreachable's rule, as for block runs.
    """
    if isinstance(error, (
        sqlalchemy.exc.OperationalError,
        sqlalchemy.exc.PendingRollbackError,
        sqlalchemy.exc.InternalError,
    )):
        return True
    from mage_ai.orchestration.db.patience import unreachable

    return isinstance(error, sqlalchemy.exc.DBAPIError) and unreachable(error)


def safe_db_query(func):
    def func_with_rollback(*args, **kwargs):
        retry_count = 0
        while True:
            try:
                return func(*args, **kwargs)
            except Exception as e:
                if not _retried(e):
                    raise
                db_connection.session.rollback()
                if retry_count >= DB_RETRY_COUNT:
                    raise e
                retry_count += 1

    return func_with_rollback


def safe_db_query_async(func):
    @wraps(func)
    async def func_with_rollback_async(*args, **kwargs):
        retry_count = 0
        while True:
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                if not _retried(e):
                    raise
                db_connection.session.rollback()
                if retry_count >= DB_RETRY_COUNT:
                    raise e
                retry_count += 1
    return func_with_rollback_async


logging.basicConfig()

if is_debug() and not os.getenv('DISABLE_DATABASE_TERMINAL_OUTPUT'):
    logging.getLogger('sqlalchemy.engine').setLevel(logging.INFO)
