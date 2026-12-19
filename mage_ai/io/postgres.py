import datetime
import hashlib
import io
import json
import re
from typing import Dict, List, Optional, Union

import numpy as np
import pandas as pd
import polars as pl
from pandas import DataFrame
from psycopg2 import connect, errors
from psycopg2.extensions import (
    TRANSACTION_STATUS_IDLE,
    TRANSACTION_STATUS_INTRANS,
    UNICODE,
)
from psycopg2.extensions import adapt as psycopg2_adapt
from psycopg2.extensions import new_array_type, register_adapter, register_type
from psycopg2.extras import (
    execute_values,
    register_default_json,
    register_default_jsonb,
)

from mage_ai.io import postgres_native, postgres_types
from mage_ai.io.base import (
    QUERY_ROW_LIMIT,
    ExportWritePolicy,
    checks_row_limit,
    shown_query,
)
from mage_ai.io.config import BaseConfigLoader, ConfigKey
from mage_ai.io.constants import (
    SQL_RESERVED_WORDS,
    UNIQUE_CONFLICT_METHOD_IGNORE,
    UNIQUE_CONFLICT_METHOD_UPDATE,
)
from mage_ai.io.sql import BaseSQL, strip_bound_comments
from mage_ai.shared.utils import clean_name

# Rows per INSERT statement when a unique constraint rules out COPY.
INSERT_PAGE_SIZE = 1000
# PostgreSQL keeps the first 63 bytes of a longer name (NAMEDATALEN - 1), cut on a character.
MAX_NAME_BYTES = 63
# Rows per COPY statement, which bounds the text held in memory at once.
COPY_CHUNK_ROWS = 50_000
UNIQUE_CONFLICT_METHODS = (UNIQUE_CONFLICT_METHOD_IGNORE, UNIQUE_CONFLICT_METHOD_UPDATE)
UUID_ARRAY = new_array_type((postgres_types.OID_UUID_ARRAY,), 'UUID[]', UNICODE)


def _adapt_numpy_scalar(value):
    """Hand psycopg2 the equivalent Python scalar."""
    return psycopg2_adapt(value.item())


def register_numpy_adapters() -> None:
    """
    Teach psycopg2 how to bind numpy scalars.

    psycopg2 rejects numpy integers and booleans outright. numpy floats reach the
    float adapter through inheritance, and numpy 2 changed their repr, so they used
    to be bound as the literal text "np.float64(0.5)".
    """
    types = [
        np.bool_,
        np.float16,
        np.float32,
        np.float64,
        np.int8,
        np.int16,
        np.int32,
        np.int64,
        np.uint8,
        np.uint16,
        np.uint32,
        np.uint64,
    ]

    for numpy_type in types:
        register_adapter(numpy_type, _adapt_numpy_scalar)


register_numpy_adapters()


# The comment on a view a compiled chain made (block/plans.py), which the chain may drop
# and create again; other views are the user's.
CHAIN_VIEW_COMMENT = 'MageML compiled chain view'

# A name PostgreSQL reads unquoted: it folds it to lower case, as SQL that writes the
# name unquoted would.
def cut_name(name: str) -> str:
    """The name PostgreSQL keeps of name: its first 63 bytes in UTF-8, whole characters."""
    encoded = name.encode('utf-8')
    if len(encoded) <= MAX_NAME_BYTES:
        return name
    return encoded[:MAX_NAME_BYTES].decode('utf-8', errors='ignore')


def refuse_merged_columns(names: Dict) -> None:
    """A ValueError when several frame columns would write one table column."""
    merged = {}
    for column, name in names.items():
        merged.setdefault(name, []).append(column)
    clashes = {name: columns for name, columns in merged.items() if len(columns) > 1}
    if clashes:
        described = '; '.join(
            f'{columns!r} all become {name!r}' for name, columns in clashes.items())
        raise ValueError(
            f'Frame columns would write one table column: {described}. Rename them before '
            'the export, or pass auto_clean_name=False to keep names as they are.')


_PLAIN_IDENTIFIER = re.compile(r'[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_$\u0080-\U0010ffff]*')


def identifier(name: str) -> str:
    """
    A schema or table name as written in a statement. A plain name stays unquoted, so a
    name configured as MyTable is the table mytable, as `SELECT * FROM MyTable` reads it;
    any other name (with a space, a dash or a leading digit) is quoted as it is.
    """
    name = str(name)
    if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
        return name
    if _PLAIN_IDENTIFIER.fullmatch(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def stored_name(name: str) -> str:
    """The name PostgreSQL stores for a name written as identifier() writes it."""
    name = str(name)
    if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
        return name[1:-1].replace('""', '"')
    if _PLAIN_IDENTIFIER.fullmatch(name):
        return name.lower()
    return name


def _tls_settings(config: BaseConfigLoader) -> dict:
    """
    POSTGRES_SSLMODE (such as verify-full) and POSTGRES_SSLROOTCERT: a CA file, or the PEM or
    base64 certificate, as IBM Cloud Databases credentials give it.
    """
    settings = {}
    if config[ConfigKey.POSTGRES_SSLMODE]:
        settings['sslmode'] = config[ConfigKey.POSTGRES_SSLMODE]
    if config[ConfigKey.POSTGRES_SSLROOTCERT]:
        from mage_ai.io.tls import ca_certificate_file

        settings['sslrootcert'] = ca_certificate_file(config[ConfigKey.POSTGRES_SSLROOTCERT])
    return settings



def _zoned_timestamps_in_utc(frame):
    """
    read_sql's timestamptz columns in UTC, as exact_types and polars give them. psycopg2's
    values carry the server's TimeZone offset, so on a server in a zone with daylight
    saving time a column with rows on both sides of a change was an object column of
    datetimes (.dt failed), and other days a column in a fixed offset. Chunked results
    (an iterator) are returned as they are.
    """
    if not isinstance(frame, DataFrame):
        return frame
    for position in range(frame.shape[1]):
        values = frame.iloc[:, position]
        if isinstance(values.dtype, pd.DatetimeTZDtype):
            frame.isetitem(position, values.dt.tz_convert('UTC'))
        elif values.dtype == object:
            present = values.dropna()
            if len(present) and all(
                isinstance(v, datetime.datetime) and v.tzinfo is not None for v in present
            ):
                frame.isetitem(position, pd.to_datetime(values, utc=True))
    return frame

class Postgres(BaseSQL):
    """
    Handles data transfer between a PostgreSQL database and the Mage app.
    """
    def __init__(
        self,
        dbname: str,
        user: str,
        password: str,
        host: str,
        port: Union[str, None] = None,
        schema: str = None,
        connection_method: str = 'direct',
        ssh_host: Union[str, None] = None,
        ssh_port: Union[str, None] = None,
        ssh_username: Union[str, None] = None,
        ssh_password: Union[str, None] = None,
        ssh_pkey: Union[str, None] = None,
        verbose=True,
        connect_timeout: int = None,
        **kwargs,
    ) -> None:
        """
        Initializes the data loader.

        Args:
            dbname (str): The name of the database to connect to.
            user (str): The user with which to connect to the database with.
            password (str): The login password for the user.
            host (str): Path to host address for database.
            port (str): Port on which the database is running.
            **kwargs: Additional settings for creating SQLAlchemy engine and connection
        """
        self.ssh_tunnel = None
        super().__init__(
            verbose=verbose,
            dbname=dbname,
            user=user,
            password=password,
            host=host,
            port=port,
            schema=schema,
            connection_method=connection_method,
            ssh_host=ssh_host,
            ssh_port=ssh_port,
            ssh_username=ssh_username,
            ssh_password=ssh_password,
            ssh_pkey=ssh_pkey,
            connect_timeout=connect_timeout,
            **kwargs,
        )

    @classmethod
    def with_config(cls, config: BaseConfigLoader) -> 'Postgres':
        return cls(
            dbname=config[ConfigKey.POSTGRES_DBNAME],
            user=config[ConfigKey.POSTGRES_USER],
            password=config[ConfigKey.POSTGRES_PASSWORD],
            host=config[ConfigKey.POSTGRES_HOST],
            port=config[ConfigKey.POSTGRES_PORT],
            schema=config[ConfigKey.POSTGRES_SCHEMA],
            connection_method=config[ConfigKey.POSTGRES_CONNECTION_METHOD],
            ssh_host=config[ConfigKey.POSTGRES_SSH_HOST],
            ssh_port=config[ConfigKey.POSTGRES_SSH_PORT],
            ssh_username=config[ConfigKey.POSTGRES_SSH_USERNAME],
            ssh_password=config[ConfigKey.POSTGRES_SSH_PASSWORD],
            ssh_pkey=config[ConfigKey.POSTGRES_SSH_PKEY],
            connect_timeout=config[ConfigKey.POSTGRES_CONNECT_TIMEOUT],
            **_tls_settings(config),
        )

    def default_database(self) -> str:
        return self.settings['dbname']

    def default_schema(self) -> str:
        """
        The profile's schema, or else the connection's current schema (the first of
        search_path), where PostgreSQL creates a table named without one. Callers name
        tables with it: None gave "database".table, which PostgreSQL reads as schema.table.
        """
        configured = self.settings.get('schema')
        if configured:
            return configured
        if getattr(self, '_current_schema', None) is None:
            current = None
            if hasattr(self, '_ctx'):
                try:
                    with self._ctx.cursor() as cursor:
                        cursor.execute('SELECT current_schema()')
                        current = cursor.fetchone()[0]
                except Exception:
                    current = None
            if not current:
                return 'public'
            self._current_schema = current
        return self._current_schema

    def open(self) -> None:
        with self.printer.print_msg('Opening connection to PostgreSQL database'):
            database = self.settings['dbname']
            host = self.settings['host']
            password = self.settings['password']
            port = self.settings['port']
            user = self.settings['user']
            keepalives = self.settings.get('keepalives', 1)
            keepalives_idle = self.settings.get('keepalives_idle', 300)
            if self.settings['connection_method'] == 'ssh_tunnel':
                ssh_setting = dict(ssh_username=self.settings['ssh_username'])
                if self.settings['ssh_pkey'] is not None:
                    ssh_setting['ssh_pkey'] = self.settings['ssh_pkey']
                else:
                    ssh_setting['ssh_password'] = self.settings['ssh_password']

                # paramiko and sshtunnel load only for a tunnel.
                from mage_ai.shared.ssh import SSHTunnelForwarder

                self.ssh_tunnel = SSHTunnelForwarder(
                    (self.settings['ssh_host'], int(self.settings['ssh_port'] or 22)),
                    remote_bind_address=(host, int(port or 5432)),
                    local_bind_address=('127.0.0.1', 0),
                    **ssh_setting,
                )
                try:
                    self.ssh_tunnel.start()
                    self.ssh_tunnel._check_is_started()
                except Exception:
                    self.ssh_tunnel.stop()
                    self.ssh_tunnel = None
                    raise

                host = '127.0.0.1'
                port = self.ssh_tunnel.local_bind_port

            connect_opts = self.settings.copy()
            # See recognized keyword parameters for psycopg2.connect()
            # https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-PARAMKEYWORDS
            unrecognized_keys = [
                'dbname',
                'schema',
                'connection_method',
                'ssh_host',
                'ssh_port',
                'ssh_username',
                'ssh_password',
                'ssh_pkey',
                "verbose"
            ]
            for key in unrecognized_keys:
                connect_opts.pop(key, None)

            connect_opts.update(
                {
                    'database': database,
                    'host': host,
                    'password': password,
                    'port': port,
                    'user': user,
                    'keepalives': keepalives,
                    'keepalives_idle': keepalives_idle,
                }
            )

            try:
                self._ctx = connect(**connect_opts)
            except Exception:
                if self.ssh_tunnel is not None:
                    self.ssh_tunnel.stop()
                    self.ssh_tunnel = None
                raise

    def __exit__(self, exc_type, *args):
        """
        Commits what the block ran when the with block ends without an error, as psycopg2's
        own connection does: execute() leaves its statements in an open transaction, which
        closing the connection discarded without a word (I-1080). After an error, closing
        rolls them back. execute() then export() still commit together, in one transaction.
        """
        connection = self.__dict__.get('_ctx')
        try:
            if (
                exc_type is None
                and connection is not None
                and not connection.closed
                and connection.info.transaction_status == TRANSACTION_STATUS_INTRANS
            ):
                connection.commit()
        finally:
            # A commit that fails (a deferred constraint, a lost connection) raises, and
            # the connection, with its SSH tunnel, was kept until the error was dropped
            # (L-221).
            self.close()

    def close(self) -> None:
        """
        Close the underlying connection to the SQL data source if open. Else will do nothing.
        """
        self._native = None
        if '_ctx' in self.__dict__:
            self._ctx.close()
            del self._ctx
        # __del__ calls close on an object whose __init__ raised before setting ssh_tunnel.
        if getattr(self, 'ssh_tunnel', None) is not None:
            self.ssh_tunnel.stop()
            self.ssh_tunnel = None
        if self.verbose and self.printer.exists_previous_message:
            print('')

    def _rollback(self) -> None:
        """
        End a failed transaction, so later statements on this connection run. psycopg2
        rejects every statement after an error until the transaction ends.
        """
        connection = self.__dict__.get('_ctx')
        if connection is not None and not connection.closed:
            try:
                connection.rollback()
            except Exception:
                pass

    def _transaction_idle(self) -> bool:
        connection = self.__dict__.get('_ctx')
        return (
            connection is not None
            and not connection.closed
            and connection.info.transaction_status == TRANSACTION_STATUS_IDLE
        )

    @checks_row_limit
    def load(
        self,
        query_string: str,
        limit: int = QUERY_ROW_LIMIT,
        display_query: Union[str, None] = None,
        verbose: bool = True,
        exact_types: bool = False,
        polars: bool = False,
        **kwargs,
    ) -> Union[DataFrame, pl.DataFrame]:
        """
        Load the result of a query.

        Args:
            exact_types (bool): Build each column from the PostgreSQL column type, so values
                keep their exact value: Int64 for integers, Decimal for numeric, bytes for
                bytea, date and time objects. pandas stores NULL and NaN in a float column
                as one value unless the column holds both. Defaults to False, which uses
                pandas read_sql: integer columns with NULLs become float64 and numeric
                becomes float.
            polars (bool): Return a Polars DataFrame with exact column types. JSON columns
                hold the JSON text.
            **kwargs: Passed to pandas read_sql. With exact_types or polars, only params is
                used.

        The query runs in a transaction that holds locks on the tables it reads. When the
        load starts that transaction, it commits it, so the client does not block other
        sessions' ALTER, DROP or TRUNCATE on those tables. A transaction already open on
        the connection, for example after execute, stays open.
        """
        started_transaction = self._transaction_idle()
        try:
            if exact_types or polars:
                frame = self.__load_typed(
                    query_string,
                    limit=limit,
                    display_query=display_query,
                    verbose=verbose,
                    polars=polars,
                    params=kwargs.get('params'),
                )
            else:
                frame = _zoned_timestamps_in_utc(super().load(
                    query_string,
                    limit=limit,
                    display_query=display_query,
                    verbose=verbose,
                    **kwargs,
                ))
        except Exception:
            self._rollback()
            raise
        if started_transaction:
            self.conn.commit()
        return frame

    def __load_typed(
        self,
        query_string: str,
        limit: int,
        display_query: Union[str, None],
        verbose: bool,
        polars: bool,
        params=None,
    ) -> Union[DataFrame, pl.DataFrame]:
        query = self._clean_query(query_string)
        if params is not None:
            query = strip_bound_comments(query)
        query = self._enforce_limit(query, limit)

        def __load():
            if polars and params is None:
                frame = self.__load_native(query)
                if frame is not None:
                    return frame
            with self.conn.cursor() as cursor:
                # psycopg2 has no reader for uuid[] and returns the array literal as text.
                register_type(UUID_ARRAY, cursor)
                if polars:
                    # Keep the JSON text. psycopg2 parses it by default.
                    register_default_json(conn_or_curs=cursor, loads=lambda text: text)
                    register_default_jsonb(conn_or_curs=cursor, loads=lambda text: text)
                cursor.execute(query, params)
                return postgres_types.frame_from_cursor(cursor, polars=polars)

        if verbose:
            message = f'Loading data with query\n\n{shown_query(display_query or query_string)}\n\n'
            with self.printer.print_msg(message):
                return __load()
        return __load()

    def __load_native(self, query: str) -> Union[pl.DataFrame, None]:
        """
        The rows through binary COPY on a connection of the Rust client, kept for the next
        loads (postgres_native.load_polars), when nothing else runs on this client's
        connection: the other connection would not see its uncommitted changes. None when
        it does not apply or fails; the psycopg2 load then runs the query.
        """
        if not postgres_native.loads_enabled() or not self._transaction_idle():
            return None
        try:
            if getattr(self, '_native', None) is None:
                host, port = self.settings.get('host'), self.settings.get('port')
                if self.ssh_tunnel is not None:
                    host, port = '127.0.0.1', self.ssh_tunnel.local_bind_port
                profile = postgres_native.connection_settings(self.settings, host, port)
                if profile is None:
                    return None
                import column_atlas_native

                self._native = column_atlas_native.PgConnection(json.dumps(profile))
            with self.conn.cursor() as cursor:
                register_type(UUID_ARRAY, cursor)
                return postgres_native.load_polars(cursor, self._native, query)
        except Exception:
            self._rollback()
            self._native = None
            return None

    def fetch_query(self, cursor, query: str) -> DataFrame:
        """
        The result of a query of a raw SQL block, with read_sql's types except that
        integer columns stay integers. read_sql turned integer columns with NULLs into
        float64.
        """
        register_type(UUID_ARRAY, cursor)
        cursor.execute(query)
        frame = postgres_types.frame_from_cursor(cursor)
        # A SQL block with exact_numbers keeps numeric values as Decimal.
        if getattr(self, 'exact_numbers', False):
            return frame
        return postgres_types.with_float_numbers(frame)

    def build_create_schema_command(
        self,
        schema_name: str
    ) -> str:
        clean_schema_name = stored_name(schema_name).replace("'", "''")
        create = f'CREATE SCHEMA {identifier(schema_name)}'.replace("'", "''")
        return f"""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = '{clean_schema_name}'
            ) THEN
                EXECUTE '{create}';
            END IF;
        END
        $$;
        """

    def table_exists(self, schema_name: str, table_name: str) -> bool:
        # The stored names: a table configured as MyTable is mytable, which the exact
        # name never matched, so replacing it failed with "already exists".
        # Without a schema the table is created in the connection's current schema, the
        # first of search_path; looking it up under no schema never found it, so replacing
        # failed with "already exists" from the second run on.
        schema = schema_name or self.default_schema()
        with self.conn.cursor() as cur:
            if schema:
                cur.execute(
                    'SELECT 1 FROM pg_tables WHERE schemaname = %s AND tablename = %s',
                    (stored_name(schema), stored_name(table_name)),
                )
            else:
                cur.execute(
                    'SELECT 1 FROM pg_tables WHERE schemaname = current_schema() '
                    'AND tablename = %s',
                    (stored_name(table_name),),
                )
            return bool(cur.rowcount)

    def _lock_creation(self, cursor, schema_name: str, table_name: str) -> bool:
        """
        Exports that find no table wait here for each other until the one that creates it
        commits. Both ran CREATE TABLE, and the second failed with "duplicate key value
        violates unique constraint pg_type_typname_nsp_index" (L-217). A transaction lock,
        released at the commit or rollback, taken only when the table is missing: an
        export into a table that exists takes none. False when the server has no advisory
        locks (a PostgreSQL-compatible database); the export goes on without it.
        """
        schema = stored_name(schema_name) if schema_name else self.default_schema()
        name = f'mage export {schema}.{stored_name(table_name)}'.encode()
        key = int.from_bytes(hashlib.blake2b(name, digest_size=8).digest(), 'big', signed=True)
        cursor.execute('SAVEPOINT mage_table_creation')
        try:
            cursor.execute('SELECT pg_advisory_xact_lock(%s)', (key,))
        except (errors.UndefinedFunction, errors.FeatureNotSupported):
            cursor.execute('ROLLBACK TO SAVEPOINT mage_table_creation')
            return False
        cursor.execute('RELEASE SAVEPOINT mage_table_creation')
        return True

    def _append_query(self, cursor, full_table_name: str, query_string: str) -> str:
        """
        INSERT ... SELECT by column name, each value cast to its column's type. By
        position, a query whose columns came in another order wrote values into the wrong
        columns, and text values (uuid and enum columns read as text) failed for uuid and
        enum columns. JSON lists go into array columns as array literals.
        """
        cursor.execute(f'SELECT * FROM ({query_string}) AS mage_append_query LIMIT 0')
        query_columns = [(d.name, d.type_code) for d in cursor.description]
        cursor.execute(
            'SELECT oid::int, typname FROM pg_type WHERE oid = ANY(%s)',
            ([oid for _, oid in query_columns],),
        )
        type_names = dict(cursor.fetchall())
        target_types = self._table_column_types(full_table_name)
        missing = [name for name, _ in query_columns if name not in target_types]
        if missing:
            raise ValueError(
                f'The query has columns that table {full_table_name} does not: '
                f'{", ".join(missing)}. Append writes columns by name.'
            )
        names, values = [], []
        for name, oid in query_columns:
            target = target_types[name]
            column = '"' + name.replace('"', '""') + '"'
            value = f'mage_append_query.{column}'
            if type_names.get(oid) in ('json', 'jsonb') and target.endswith('[]'):
                value = f"translate({value}::text, '[]', '{{}}')"
            names.append(column)
            values.append(f'{value}::{target}')
        return (
            f'INSERT INTO {full_table_name} ({", ".join(names)})\n'
            f'SELECT {", ".join(values)}\nFROM ({query_string}) AS mage_append_query'
        )

    def relation_kind(self, schema_name: Optional[str], name: str) -> Optional[str]:
        """'table', 'view', or another pg_class kind letter; None when nothing has the name."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                'SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace '
                'WHERE n.nspname = %s AND c.relname = %s',
                (stored_name(schema_name or self.default_schema()), stored_name(name)),
            )
            row = cursor.fetchone()
        if row is None:
            return None
        return dict(r='table', p='table', v='view').get(row[0], row[0])

    def _drop_chain_views_reading(self, cursor, full_name: str) -> List[str]:
        """
        Drops the compiled chain views that read the relation, directly or through other
        views, so it can be dropped: the run that replaces it creates them again, as they
        come after it. When something else reads it (a view or materialized view of the
        user's), nothing is dropped, and dropping the relation fails as it did before.
        """
        cursor.execute(
            """
            WITH RECURSIVE readers(oid) AS (
                SELECT r.ev_class FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
                WHERE d.refobjid = %(name)s::regclass AND r.ev_class <> %(name)s::regclass
                UNION
                SELECT r.ev_class FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
                JOIN readers ON d.refobjid = readers.oid WHERE r.ev_class <> readers.oid
            )
            SELECT format('%%I.%%I', n.nspname, c.relname),
                   c.relkind = 'v' AND obj_description(c.oid, 'pg_class') = %(comment)s
            FROM readers JOIN pg_class c ON c.oid = readers.oid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            """,
            dict(name=full_name, comment=CHAIN_VIEW_COMMENT),
        )
        readers = cursor.fetchall()
        if not readers or not all(chain_view for _, chain_view in readers):
            return []
        names = sorted(name for name, _ in readers)
        cursor.execute(f'DROP VIEW IF EXISTS {", ".join(names)} CASCADE')
        print(f'Dropped the compiled chain views that read {full_name}: {", ".join(names)}. '
              'The blocks after it create them again.')
        return names

    def create_view(self, schema_name: Optional[str], name: str, query_string: str) -> None:
        """
        Makes the name a view of the query, in place of a table or an earlier view of the
        name: a compiled chain's intermediate block (block/plans.py), which PostgreSQL plans
        with the block that reads it. One transaction: a reader sees the old relation or the
        new view.
        """
        schema_name = schema_name or self.default_schema()
        full_name = self._full_table_name(schema_name, name)
        query = query_string.strip().rstrip(';').rstrip()
        kind = self.relation_kind(schema_name, name)
        try:
            with self.conn.cursor() as cursor:
                cursor.execute(self.build_create_schema_command(schema_name))
                if kind in ('table', 'view'):
                    self._drop_chain_views_reading(cursor, full_name)
                    cursor.execute(f'DROP {kind.upper()} {full_name}')
                cursor.execute(f'CREATE VIEW {full_name} AS\n{query}')
                cursor.execute(
                    f'COMMENT ON VIEW {full_name} IS %s', (CHAIN_VIEW_COMMENT,),
                )
            self.conn.commit()
        except BaseException:
            self._rollback()
            raise

    def drop_view(self, schema_name: Optional[str], name: str) -> None:
        """
        Drops the compiled chain view of the name, so a block that ran as a view writes its
        table again. A view the user made is left alone.
        """
        schema_name = schema_name or self.default_schema()
        if self.relation_kind(schema_name, name) != 'view':
            return
        full_name = self._full_table_name(schema_name, name)
        try:
            with self.conn.cursor() as cursor:
                cursor.execute(
                    "SELECT obj_description(%s::regclass, 'pg_class')", (full_name,),
                )
                if cursor.fetchone()[0] != CHAIN_VIEW_COMMENT:
                    return
                self._drop_chain_views_reading(cursor, full_name)
                cursor.execute(f'DROP VIEW {full_name}')
            self.conn.commit()
        except BaseException:
            self._rollback()
            raise

    def _before_drop_table(self, cursor, full_table_name: str) -> None:
        self._drop_chain_views_reading(cursor, full_table_name)

    def _full_table_name(self, schema_name: Optional[str], table_name: str) -> str:
        if schema_name:
            return f'{identifier(schema_name)}.{identifier(table_name)}'
        return identifier(table_name)

    def _table_column_types(self, full_table_name: str) -> Dict[str, str]:
        with self.conn.cursor() as cursor:
            cursor.execute(
                'SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute '
                'WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped',
                (full_table_name,),
            )
            return dict(cursor.fetchall())

    @staticmethod
    def _conflict_method(unique_conflict_method: Union[str, None]) -> Union[str, None]:
        if unique_conflict_method is None:
            return None
        method = str(unique_conflict_method).strip().upper()
        if method not in UNIQUE_CONFLICT_METHODS:
            raise ValueError(
                f'unique_conflict_method must be one of {", ".join(UNIQUE_CONFLICT_METHODS)}, '
                f'got {unique_conflict_method!r}.'
            )
        return method

    @staticmethod
    def _raise_on_duplicate_keys(frame, key_columns: List[str]) -> None:
        """
        ON CONFLICT DO UPDATE fails when one statement touches a key twice, and rows go
        out in pages, so duplicates would fail or succeed depending on the page size.
        Rows with a NULL key never conflict in PostgreSQL and are left out.
        """
        if isinstance(frame, pl.DataFrame):
            keys = frame.select(key_columns).drop_nulls()
            duplicated = keys.filter(keys.is_duplicated()).unique(maintain_order=True)
            count = keys.is_duplicated().sum()
            examples = duplicated.head(5).rows()
        else:
            keys = frame[key_columns].dropna()
            mask = keys.duplicated(keep=False)
            count = int(mask.sum())
            examples = list(
                keys[mask].drop_duplicates().head(5).itertuples(index=False, name=None),
            )
        if count:
            raise ValueError(
                f'{count} rows share a value of {key_columns} with another row in this '
                f'export, for example {examples}. ON CONFLICT DO UPDATE cannot change the '
                'same row twice in one statement. Remove the duplicates before exporting.'
            )

    def export(
        self,
        df,
        schema_name: str = None,
        table_name: str = None,
        if_exists: ExportWritePolicy = ExportWritePolicy.REPLACE,
        index: bool = False,
        verbose: bool = True,
        allow_reserved_words: Optional[bool] = None,
        auto_clean_name: bool = True,
        case_sensitive: bool = False,
        cascade_on_drop: bool = False,
        drop_table_on_replace: bool = False,
        overwrite_types: Dict = None,
        query_string: Union[str, None] = None,
        unique_conflict_method: str = None,
        unique_constraints: List[str] = None,
        skip_semicolon_at_end: bool = False,
        insert_page_size: int = INSERT_PAGE_SIZE,
        **kwargs,
    ) -> None:
        """
        Export a pandas or Polars DataFrame to a table, creating the schema and table when
        they do not exist.

        Each value is rendered in the text input format of its target column: the column
        type of an existing table, or for a new table a type chosen from the column dtype.
        Rows go through COPY, or through INSERT ... ON CONFLICT pages of insert_page_size
        rows when unique_conflict_method and unique_constraints are both set.

        Args:
            unique_conflict_method (str): UPDATE or IGNORE, in any case. UPDATE raises
                ValueError when two rows share a key, because PostgreSQL rejects updating a
                row twice in one statement. IGNORE keeps the first of them.
            unique_constraints (List[str]): Columns of the unique index ON CONFLICT uses.
        """
        # Every name is quoted here, so a reserved word (day, date, name) can be a column
        # name as it is; it became _day, and a SQL block's upstream table kept day (I-1066).
        if allow_reserved_words is None:
            allow_reserved_words = True
        if query_string:
            try:
                return super().export(
                    df,
                    schema_name=schema_name,
                    table_name=table_name,
                    if_exists=if_exists,
                    index=index,
                    verbose=verbose,
                    allow_reserved_words=allow_reserved_words,
                    auto_clean_name=auto_clean_name,
                    case_sensitive=case_sensitive,
                    cascade_on_drop=cascade_on_drop,
                    drop_table_on_replace=drop_table_on_replace,
                    overwrite_types=overwrite_types,
                    query_string=query_string,
                    unique_conflict_method=unique_conflict_method,
                    unique_constraints=unique_constraints,
                    skip_semicolon_at_end=skip_semicolon_at_end,
                    **kwargs,
                )
            except Exception:
                self._rollback()
                raise

        if table_name is None:
            raise Exception('Please provide a table_name argument in the export method.')
        if schema_name is None:
            schema_name = self.default_schema()
        full_table_name = self._full_table_name(schema_name, table_name)

        method = self._conflict_method(unique_conflict_method)
        # Without unique_constraints there is no ON CONFLICT target, and rows go through COPY.
        if not unique_constraints:
            method = None

        frame = df
        if isinstance(frame, dict):
            frame = DataFrame([frame])
        elif isinstance(frame, list):
            frame = DataFrame(frame)
        elif isinstance(frame, pl.LazyFrame):
            frame = frame.collect()
        if isinstance(frame, DataFrame) and index:
            frame = frame.reset_index()

        def clean(column: str) -> str:
            # Cut as PostgreSQL stores it: a longer name was cut on create, and each later
            # export into that table failed to find the column by its full name (L-239).
            return cut_name(self._clean_column_name(
                column,
                allow_reserved_words=allow_reserved_words,
                auto_clean_name=auto_clean_name,
                case_sensitive=case_sensitive,
            ))

        originals = list(frame.columns)
        keys = list(unique_constraints or [])

        def candidates(column) -> List[str]:
            """
            Names a frame column may have in an existing table. Mage prefixes names on its
            reserved word list with an underscore, which covers common names such as name,
            date, value and status. Tables Mage created have the prefixed name; tables
            created elsewhere usually have the plain one.
            """
            names = [clean(column), str(column)]
            if auto_clean_name:
                plain = clean_name(str(column), case_sensitive=case_sensitive)
                names.append(plain)
                # A table an export made before 0.9.4 has the prefixed name (_day).
                if plain.upper() in SQL_RESERVED_WORDS:
                    names.append(f'_{plain}')
            return list(dict.fromkeys(cut_name(name) for name in names))

        def __process():
            nonlocal frame
            with self.conn.cursor() as cursor:
                table_exists = self.table_exists(schema_name, table_name)
                if not table_exists and self._lock_creation(cursor, schema_name, table_name):
                    # Made by an export that held the lock and committed meanwhile.
                    table_exists = self.table_exists(schema_name, table_name)
                if schema_name:
                    cursor.execute(self.build_create_schema_command(schema_name))
                create_table = not table_exists
                if table_exists:
                    if ExportWritePolicy.FAIL == if_exists:
                        raise ValueError(f'Table \'{full_table_name}\' already exists in database.')
                    elif ExportWritePolicy.REPLACE == if_exists:
                        if drop_table_on_replace:
                            self._before_drop_table(cursor, full_table_name)
                            command = f'DROP TABLE {full_table_name}'
                            if cascade_on_drop:
                                command = f'{command} CASCADE'
                            cursor.execute(command)
                            create_table = True
                        else:
                            cursor.execute(f'DELETE FROM {full_table_name}')

                if create_table:
                    names = {column: clean(column) for column in originals}
                    cut = [column for column in originals
                           if len(str(column).encode('utf-8')) > MAX_NAME_BYTES]
                    if cut:
                        print(f'PostgreSQL keeps {MAX_NAME_BYTES} bytes of a column name: '
                              + ', '.join(f'{c!r} is {names[c]!r}' for c in cut) + '.')
                else:
                    target_types = self._table_column_types(full_table_name)
                    names = {}
                    for column in originals:
                        match = next((n for n in candidates(column) if n in target_types), None)
                        if match is None:
                            raise ValueError(
                                f'Column {column!r} is not in table {full_table_name}, which '
                                f'has {sorted(target_types)}. Tried {candidates(column)}.'
                            )
                        names[column] = match
                # Columns that clean or cut to one name (a b, a-b and a.b are all a_b) ended
                # in "AttributeError: 'DataFrame' object has no attribute 'dtype'" (L-240).
                refuse_merged_columns(names)

                if isinstance(frame, pl.DataFrame):
                    frame = frame.rename({str(k): v for k, v in names.items()})
                else:
                    frame = frame.rename(columns=names)
                columns = [names[column] for column in originals]
                key_columns = [names.get(key, clean(key)) for key in keys]

                if method == UNIQUE_CONFLICT_METHOD_UPDATE:
                    self._raise_on_duplicate_keys(frame, key_columns)

                if create_table:
                    if isinstance(frame, pl.DataFrame):
                        target_types = {
                            column: postgres_types.polars_column_type(frame.schema[column])
                            for column in columns
                        }
                    else:
                        target_types = {
                            column: postgres_types.pandas_column_type(frame[column])
                            for column in columns
                        }
                    # gen_table_creation_query applies overwrite_types to this mapping.
                    # The keys are passed already cleaned, so they match the column names.
                    cursor.execute(self.build_create_table_command(
                        target_types,
                        identifier(schema_name) if schema_name else schema_name,
                        identifier(table_name),
                        auto_clean_name=False,
                        case_sensitive=case_sensitive,
                        unique_constraints=key_columns,
                        overwrite_types=overwrite_types,
                        skip_semicolon_at_end=skip_semicolon_at_end,
                    ))

                insert_columns = ', '.join(f'"{column}"' for column in columns)

                if method:
                    rendered = postgres_types.render_columns(frame, columns, target_types)
                    commands = [
                        f'INSERT INTO {full_table_name} ({insert_columns})',
                        'VALUES %s',
                        'ON CONFLICT ({})'.format(', '.join(f'"{c}"' for c in key_columns)),
                    ]
                    if method == UNIQUE_CONFLICT_METHOD_UPDATE:
                        updates = ', '.join(f'"{c}" = EXCLUDED."{c}"' for c in columns)
                        commands.append(f'DO UPDATE SET {updates}')
                    else:
                        commands.append('DO NOTHING')
                    # Each value is text cast to its column type, as COPY parses it.
                    template = '(' + ', '.join(
                        f'%s::{target_types[column]}' for column in columns
                    ) + ')'
                    execute_values(
                        cursor,
                        '\n'.join(commands),
                        list(zip(*rendered)) if rendered else [],
                        template=template,
                        page_size=insert_page_size,
                    )
                else:
                    # Binary COPY encoded in Rust when every column encodes to the table's
                    # type (postgres_native.py); COPY text otherwise.
                    unsent = 'binary COPY is off'
                    if postgres_native.enabled():
                        unsent = postgres_native.copy(
                            cursor,
                            full_table_name,
                            frame,
                            columns,
                            self._table_column_types(full_table_name),
                        )
                    rendered = []
                    if unsent is not None:
                        rendered = postgres_types.render_columns(frame, columns, target_types)
                    row_count = len(rendered[0]) if rendered else 0
                    for start in range(0, row_count, COPY_CHUNK_ROWS):
                        chunk = [column[start:start + COPY_CHUNK_ROWS] for column in rendered]
                        cursor.copy_expert(
                            f'COPY {full_table_name} ({insert_columns}) FROM STDIN',
                            io.StringIO(postgres_types.copy_text(chunk)),
                        )
            self.conn.commit()

        try:
            if verbose:
                with self.printer.print_msg(f'Exporting data to \'{full_table_name}\''):
                    __process()
            else:
                __process()
        except errors.InvalidColumnReference as err:
            self._rollback()
            raise ValueError(
                f'ON CONFLICT ({", ".join(map(str, keys))}) needs a unique index or constraint on '
                f'exactly those columns of {full_table_name}. PostgreSQL reported: {err}'
            ) from err
        except Exception:
            self._rollback()
            raise

    def execute(self, query_string: str, **query_vars) -> None:
        """
        Sends query to the connected database.

        Args:
            query_string (str): SQL query string to apply on the connected database.
            query_vars: Variable values to fill in when using format strings in query.
        """
        with self.printer.print_msg(f'Executing query \'{shown_query(query_string)}\''):
            query_string = self._clean_query(query_string)
            try:
                with self.conn.cursor() as cur:
                    cur.execute(query_string, query_vars)
            except Exception:
                self._rollback()
                raise
