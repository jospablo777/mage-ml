
import functools
import json
import logging
import os
import re
import time
import uuid
from typing import IO, Any, Dict, List, Optional, Tuple, Union

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
from pandas import DataFrame, Series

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
from mage_ai.io.export_utils import PandasTypes
from mage_ai.io.sql import BaseSQL
from mage_ai.shared.parsers import encode_complex
from mage_ai.shared.utils import clean_name

logger = logging.getLogger(__name__)

# How long a connection waits for a database file that another process has open for
# writing: DuckDB allows one writing process per file, and blocks of one pipeline that run
# in parallel run in separate processes.
# A setting is a DuckDB option name; values are quoted here, never put in the SQL as given.
_SETTING_NAME = re.compile(r'^[a-z][a-z0-9_]*$')
# Settings that carry credentials: they belong in environment variables or DuckDB secrets
# (CREATE SECRET), not in a profile that blocks, logs and run records may print. An Azure
# connection string carries the account key (L-243).
_SECRET_SETTINGS = re.compile(
    r'(secret|password|token|access_key|session|credential|connection_string)')


def settings_statements(settings: Any) -> List[str]:
    """
    The SET statements for a profile's DUCKDB_SETTINGS (I-1065): DuckDB options such as
    memory_limit, threads, temp_directory, s3_endpoint and s3_url_style, applied on every
    MageML DuckDB connection (Python, SQL blocks, R, Rust); they could be SET only inside a
    raw SQL block, for that block's connection.
    """
    if settings in (None, '', 'None'):
        return []
    if isinstance(settings, str):
        settings = json.loads(settings)
    if not isinstance(settings, dict):
        raise ValueError('DUCKDB_SETTINGS is a map of DuckDB settings to their values.')
    statements = []
    for name, value in settings.items():
        name = str(name).strip().lower()
        if not _SETTING_NAME.match(name):
            raise ValueError(f'DUCKDB_SETTINGS: {name!r} is not a DuckDB setting name.')
        if _SECRET_SETTINGS.search(name):
            raise ValueError(
                f'DUCKDB_SETTINGS: {name} holds a credential. Set it in an environment '
                'variable or with CREATE SECRET, not in io_config.yaml.')
        if isinstance(value, bool):
            literal = 'true' if value else 'false'
        elif isinstance(value, (int, float)):
            literal = repr(value)
        elif isinstance(value, str):
            literal = "'" + value.replace("'", "''") + "'"
        else:
            raise ValueError(f'DUCKDB_SETTINGS: {name} is a {type(value).__name__}; give a '
                             'text, number or true/false.')
        statements.append(f'SET {name} = {literal}')
    return statements


LOCK_TIMEOUT_SECONDS = float(os.getenv('MAGE_DUCKDB_LOCK_TIMEOUT', '300'))
# How long a database file that is not valid yet is waited for: blocks that run at the same
# time open a new file together, and the one that creates it writes its header a moment after
# the file appears. A file that stays invalid is damaged, and says so after this.
NEW_FILE_SECONDS = 5.0


def project_database(database: str, repo_path: str = None) -> str:
    """
    DUCKDB_DATABASE as a path: a relative file is in the project, as Rust and R blocks (which
    run in the project's folder) open it. Python opened it from the server's working
    directory, so `mage start project` run from the project's parent wrote another file
    there (I-949). A file that exists only there is still used, with a warning, so an
    upgraded project keeps its data until it is moved.
    """
    if (
        not database
        or database.startswith((':memory:', 'md:', 'motherduck:'))
        or '://' in database
        or os.path.isabs(database)
    ):
        return database
    if repo_path is None:
        try:
            from mage_ai.settings.repo import get_repo_path

            repo_path = get_repo_path()
        except Exception:
            return database
    if not repo_path:
        return database
    in_project = os.path.join(repo_path, database)
    in_working_directory = os.path.abspath(database)
    if (
        os.path.exists(in_project)
        or not os.path.exists(in_working_directory)
        or os.path.abspath(in_project) == in_working_directory
    ):
        return in_project
    if in_working_directory not in _warned:
        _warned.add(in_working_directory)
        print(
            f'[DuckDB] DUCKDB_DATABASE {database} is a file relative to the project, '
            f'{in_project}, and only {in_working_directory} exists: MageML before 0.7.0 '
            'opened it from the working directory. That file is used now; move it into the '
            'project (or give DUCKDB_DATABASE as an absolute path) so every block language '
            'opens the same database.',
            flush=True,
        )
    return in_working_directory


_warned = set()

# The storage format DuckDB 2 writes project files in. R blocks (rv's duckdb) run DuckDB 1.5,
# which can't open a file in DuckDB 2's own format ("version number 69, but we can only read
# versions between 64 and 68"), so a file a Python block wrote with DuckDB 2 broke every R
# block that read it. Rust blocks write this format too. MAGE_DUCKDB_STORAGE_VERSION
# overrides it: latest once every language runs DuckDB 2.
STORAGE_VERSION_ENV = 'MAGE_DUCKDB_STORAGE_VERSION'
SHARED_STORAGE_VERSION = 'v1.5.0'


def file_config(database: str, config: dict = None) -> dict:
    """
    duckdb.connect's config for a database file: on DuckDB 2 and later, the storage format
    every block language reads, unless the caller or MAGE_DUCKDB_STORAGE_VERSION chose one.
    DuckDB 1 writes a format they all read already, and in-memory databases have no file.
    """
    config = dict(config or {})
    in_memory = not database or database == ':memory:' or database.startswith(':memory:')
    major = int(duckdb.__version__.split('.')[0])
    if major >= 2 and not in_memory and 'storage_compatibility_version' not in config:
        config['storage_compatibility_version'] = (
            os.getenv(STORAGE_VERSION_ENV) or SHARED_STORAGE_VERSION)
    return config


def connect_waiting_for_lock(database: str, timeout: float = None, **kwargs):
    """
    duckdb.connect, waiting while another process holds the database file's write lock.
    Parallel blocks of a pipeline used to fail at once with "Could not set lock on file".
    """
    timeout = LOCK_TIMEOUT_SECONDS if timeout is None else timeout
    started = time.monotonic()
    deadline = started + timeout
    delay = 0.05
    while True:
        try:
            if not kwargs.get('read_only'):
                kwargs['config'] = file_config(database, kwargs.get('config'))
            return duckdb.connect(database, **kwargs)
        except duckdb.IOException as error:
            if 'not a valid duckdb database file' in str(error).lower():
                # Another block is creating the file (I-638).
                if time.monotonic() - started >= NEW_FILE_SECONDS:
                    raise
                time.sleep(delay)
                delay = min(delay * 2, 0.5)
                continue
            if 'lock' not in str(error).lower():
                raise
            if time.monotonic() >= deadline:
                raise duckdb.IOException(
                    f'The DuckDB database {database} is open for writing in another process, '
                    f'and MageML waited {timeout:.0f} s for it. DuckDB allows one writing '
                    'process per database file: close the other connection (a notebook, '
                    'another run, a DuckDB shell), or give blocks that run at the same time '
                    'separate databases. MAGE_DUCKDB_LOCK_TIMEOUT sets the wait in seconds. '
                    f'DuckDB said: {error}'
                ) from error
            time.sleep(delay)
            delay = min(delay * 2, 1.0)


class DuckDB(BaseSQL):
    def __init__(
            self,
            database: str,
            motherduck_token: str = None,
            schema: str = None,
            verbose: bool = True,
            duckdb_settings: Dict[str, Any] = None,
            **kwargs,) -> None:
        """
        Initializes settings to connect to duck. duckdb_settings (the profile's
        DUCKDB_SETTINGS) are SET on the connection, as R and Rust blocks set them.
        """
        super().__init__(
            database=database,
            motherduck_token=motherduck_token,
            schema=schema,
            verbose=verbose,
            duckdb_settings=duckdb_settings,
            **kwargs
        )
        self.open()

    @classmethod
    def with_config(cls, config: BaseConfigLoader) -> 'DuckDB':
        return cls(
            database=config[ConfigKey.DUCKDB_DATABASE],
            motherduck_token=config[ConfigKey.MOTHERDUCK_TOKEN],
            schema=config[ConfigKey.DUCKDB_SCHEMA],
            duckdb_settings=config[ConfigKey.DUCKDB_SETTINGS],
        )

    def default_schema(self) -> str:
        return self.settings.get('schema') or 'main'

    def close(self) -> None:
        """
        Close the underlying connection to the SQL data source if open. Else will do nothing.
        """
        connection = getattr(self, '_ctx', None)
        if connection is not None:
            connection.close()
            self._ctx = None

    def open(self) -> None:
        """Opens the connection unless it is open: `with DuckDB(...)` opened it twice."""
        if getattr(self, '_ctx', None) is not None:
            return
        with self.printer.print_msg('Opening connection to DuckDB'):
            conn_kwargs = dict(
                read_only=False,
            )
            database_url = project_database(self.settings['database'])
            if database_url and database_url.startswith('md:'):
                config = dict(
                    autoload_known_extensions=False,
                    custom_user_agent='MAGE',
                )
                if self.settings.get('motherduck_token'):
                    config['motherduck_token'] = self.settings.get('motherduck_token')
                conn_kwargs['config'] = config
            self._ctx = connect_waiting_for_lock(database_url, **conn_kwargs)
            for statement in settings_statements(self.settings.get('duckdb_settings')):
                self._ctx.execute(statement)

    def _append_query(self, cursor, full_table_name: str, query_string: str) -> str:
        """
        Appends by column name: by position, a query whose columns came in another order
        wrote values into the wrong columns.
        """
        return f'INSERT INTO {full_table_name} BY NAME\n{query_string}'

    @checks_row_limit
    def load(
        self,
        query_string: str,
        limit: int = QUERY_ROW_LIMIT,
        display_query: Union[str, None] = None,
        verbose: bool = True,
        exact_types: bool = False,
        polars: bool = False,
        nullable_integers: bool = False,
        **kwargs,
    ) -> Union[DataFrame, pl.DataFrame]:
        """
        Loads the result of a query.

        nullable_integers=True returns read_sql's types, except that integer columns stay
        integers: nullable Int64 or UInt64, and Python ints for HUGEINT and UHUGEINT.
        read_sql turned integer columns with NULL into float64. SQL blocks load with it.

        By default the result goes through pandas.read_sql, as before. exact_types=True
        returns pyarrow-backed pandas columns built from DuckDB's Arrow result, which keep
        integer widths, integers with NULL, decimals, lists, intervals and UUIDs.
        polars=True returns a Polars frame. In both, zoned timestamps are in UTC; DuckDB
        exports them in the session time zone. UHUGEINT columns, and HUGEINT columns in
        Polars, are read as text and returned as exact integers. The Arrow paths read the
        result in columns instead of building Python rows: 0.04 s instead of 4.3 s for
        1,000,000 rows.
        """
        if nullable_integers and not (exact_types or polars):
            return self.__load_nullable_integers(
                query_string, limit, display_query, verbose, kwargs.get('params') or None,
            )
        if not (exact_types or polars):
            return super().load(
                query_string,
                limit=limit,
                display_query=display_query,
                verbose=verbose,
                **kwargs,
            )
        query = self._enforce_limit(self._clean_query(query_string), limit)
        message = 'Loading data'
        if verbose:
            message += f' with query\n\n{shown_query(display_query or query)}\n\n'
        params = kwargs.get('params') or None
        with self.printer.print_msg(message):
            relation = self.conn.sql(query, params=params)
            # DuckDB exports HUGEINT and UHUGEINT as decimal128(38, 0). UHUGEINT values
            # above 2**127 wrap around (the largest arrives as -1), and Polars rounds
            # HUGEINT values of 39 digits to 38. These columns are read as text and
            # rebuilt as exact integers.
            wide = {
                name: str(kind) for name, kind in zip(relation.columns, relation.types)
                if str(kind) == 'UHUGEINT' or (polars and str(kind) == 'HUGEINT')
            }
            if wide:
                replaced = ', '.join(f'{_quote(n)}::VARCHAR AS {_quote(n)}' for n in wide)
                relation = self.conn.sql(
                    f'SELECT * REPLACE ({replaced}) FROM ({query}) AS mage_query',
                    params=params,
                )
            table = _zoned_timestamps_in_utc(relation.to_arrow_table())
        if polars:
            frame = pl.from_arrow(_intervals_for_polars(table))
            return frame.with_columns(
                pl.Series(
                    name,
                    [None if v is None else int(v) for v in frame[name].to_list()],
                    dtype=pl.UInt128 if kind == 'UHUGEINT' else pl.Int128,
                )
                for name, kind in wide.items()
            )
        frame = table.to_pandas(types_mapper=pd.ArrowDtype)
        for name in wide:
            frame[name] = pd.Series(
                [None if v is None or v is pd.NA else int(v) for v in frame[name].tolist()],
                index=frame.index,
                dtype=object,
            )
        return frame

    def __load_nullable_integers(
        self,
        query_string: str,
        limit: int,
        display_query: Union[str, None],
        verbose: bool,
        params,
    ) -> DataFrame:
        query = self._enforce_limit(self._clean_query(query_string), limit)
        message = 'Loading data'
        if verbose:
            message += f' with query\n\n{shown_query(display_query or query)}\n\n'
        with self.printer.print_msg(message):
            relation = self.conn.sql(query, params=params)
            names, kinds = relation.columns, [str(kind) for kind in relation.types]
            rows = relation.fetchall()
        return _nullable_integer_frame(names, kinds, rows)

    def fetch_query(self, cursor, query: str) -> Any:
        """
        The rows of a raw SQL block's statement, with the types its other paths give:
        integer columns stay integers. pandas.read_sql printed a warning on each raw DuckDB
        block, since it supports SQLAlchemy connections only (I-1064).
        """
        result = self.conn.execute(query)
        description = result.description or []
        rows = result.fetchall() if description else []
        return _nullable_integer_frame(
            [column[0] for column in description],
            [str(column[1]) for column in description],
            rows,
        )

    def table_exists(self, schema_name: str, table_name: str) -> bool:
        if schema_name is None or len(schema_name) == 0:
            schema_name = 'main'
        with self.conn.cursor() as cur:
            cur.execute('\n'.join([
                'SELECT * FROM information_schema.tables',
                f'WHERE table_schema = \'{schema_name}\' AND table_name = \'{table_name}\'',
            ]))
            result = cur.fetchall()
            return len(result) >= 1

    def relation_type(self, schema_name: str, name: str) -> Optional[str]:
        """'BASE TABLE', 'VIEW' or another relation type; None when nothing has the name."""
        # fetchall, not fetchone: DuckDB 2 keeps a result unfinished until a fetch returns no
        # rows, and the connection refuses other work meanwhile (ResourceInUseException).
        rows = self.conn.execute(
            'SELECT table_type FROM information_schema.tables '
            'WHERE table_schema = ? AND table_name = ?',
            [schema_name or 'main', name],
        ).fetchall()
        return rows[0][0] if rows else None

    def create_view(self, schema_name: str, name: str, query_string: str) -> None:
        """
        Makes the name a view of the query, in place of a table of the name: a compiled
        chain's intermediate block (block/plans.py), which DuckDB plans with its reader.
        """
        schema_name = schema_name or self.default_schema()
        full_name = f'{_quote(schema_name)}.{_quote(name)}'
        query = query_string.strip().rstrip(';').rstrip()
        self.conn.execute('BEGIN TRANSACTION')
        try:
            self.conn.execute(f'CREATE SCHEMA IF NOT EXISTS {_quote(schema_name)}')
            if self.relation_type(schema_name, name) == 'BASE TABLE':
                self.conn.execute(f'DROP TABLE {full_name}')
            self.conn.execute(f'CREATE OR REPLACE VIEW {full_name} AS {query}')
            self.conn.execute('COMMIT')
        except BaseException:
            self.conn.execute('ROLLBACK')
            raise

    def drop_view(self, schema_name: str, name: str) -> None:
        """Drops a view of the name, so a block that ran as a view writes its table again."""
        schema_name = schema_name or self.default_schema()
        if self.relation_type(schema_name, name) == 'VIEW':
            self.conn.execute(f'DROP VIEW {_quote(schema_name)}.{_quote(name)}')

    def export(
        self,
        df: Union[DataFrame, pl.DataFrame, pl.LazyFrame, pa.Table, Dict, List],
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
        **kwargs,
    ) -> None:
        """
        Exports a pandas or Polars frame, a LazyFrame or an Arrow table to a DuckDB table.

        DuckDB reads the frame through Arrow, so new tables get the frame's own types:
        integers of each width, nullable integers, floats, booleans, decimals, zoned
        timestamps, intervals, bytes, lists and structs. Dicts and nested values in pandas
        object columns are stored as JSON. Rows are inserted by column name, and the
        export runs in one transaction, so a failure leaves the table unchanged.

        Args:
            unique_conflict_method (str): UPDATE or IGNORE, in any case. UPDATE raises
                ValueError when two rows share a key; DuckDB would keep the first of them
                without an error. IGNORE keeps the first of them.
            unique_constraints (List[str]): Columns of the unique constraint ON CONFLICT
                uses. New tables are created with it.
        """
        # Every name is quoted here, so a reserved word (day, date, name) can be a column
        # name as it is; it became _day, and a SQL block's upstream table kept day (I-1066).
        if allow_reserved_words is None:
            allow_reserved_words = True
        if query_string:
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
        if table_name is None:
            raise Exception('Please provide a table_name argument in the export method.')
        schema_name = schema_name or self.default_schema()
        full_table_name = f'{_quote(schema_name)}.{_quote(table_name)}'

        method = _conflict_method(unique_conflict_method) if unique_constraints else None
        frame = df
        if isinstance(frame, dict):
            frame = DataFrame([frame])
        elif isinstance(frame, list):
            frame = DataFrame(frame)
        lazy = None
        if isinstance(frame, pl.LazyFrame):
            if unique_constraints:
                # Checked for repeated and NULL keys in memory.
                frame = frame.collect()
            else:
                # Inserted as it is computed: collected first, the whole table was in
                # memory (8.7 GB for 10.7 million rows) before the first row went in (F-03).
                lazy, frame = frame, pl.DataFrame(schema=frame.collect_schema())
        if isinstance(frame, DataFrame) and index:
            frame = frame.reset_index()
        table, column_types = duckdb_arrow(frame)

        def clean(column: str) -> str:
            return self._clean_column_name(
                str(column),
                allow_reserved_words=allow_reserved_words,
                auto_clean_name=auto_clean_name,
                case_sensitive=case_sensitive,
            )

        def candidates(column: str) -> List[str]:
            # Mage prefixes reserved words with an underscore. Tables Mage created have the
            # prefixed name; tables created elsewhere usually have the plain one.
            names = [clean(column), str(column)]
            if auto_clean_name:
                plain = clean_name(str(column), case_sensitive=case_sensitive)
                names.append(plain)
                # A table an export made before 0.9.4 has the prefixed name (_day).
                if plain.upper() in SQL_RESERVED_WORDS:
                    names.append(f'_{plain}')
            return list(dict.fromkeys(names))

        def __process():
            view = None
            existing = self.table_exists(schema_name, table_name)
            create = not existing
            self.conn.execute('BEGIN TRANSACTION')
            try:
                self.conn.execute(f'CREATE SCHEMA IF NOT EXISTS {_quote(schema_name)}')
                if existing:
                    if ExportWritePolicy.FAIL == if_exists:
                        raise ValueError(f'Table {full_table_name} already exists.')
                    if ExportWritePolicy.REPLACE == if_exists:
                        if drop_table_on_replace:
                            cascade = ' CASCADE' if cascade_on_drop else ''
                            self.conn.execute(f'DROP TABLE {full_table_name}{cascade}')
                            create = True
                        else:
                            self.conn.execute(f'DELETE FROM {full_table_name}')

                target = {} if create else self._table_column_types(schema_name, table_name)
                if create:
                    names = [clean(c) for c in table.column_names]
                else:
                    names = []
                    for column in table.column_names:
                        match = next((n for n in candidates(column) if n in target), None)
                        if match is None:
                            raise ValueError(
                                f'Column {column!r} is not in table {full_table_name}, which '
                                f'has {sorted(target)}. Tried {candidates(column)}.'
                            )
                        names.append(match)
                if len(set(names)) != len(names):
                    raise ValueError(
                        'Columns would have the same name after cleaning, and one would '
                        f'overwrite the other: {table.column_names} -> {names}.',
                    )
                renamed = table.rename_columns(names)
                final = dict(zip(table.column_names, names))
                expressions = {final[k]: v for k, v in column_types.items()}
                for name, field in zip(names, renamed.schema):
                    timestamp = TIMESTAMP_TYPES.get(getattr(field.type, 'unit', None))
                    if (
                        pa.types.is_timestamp(field.type)
                        and target.get(name) in TIMESTAMP_TYPES.values()
                        and target[name] != timestamp
                    ):
                        # DuckDB has no cast between TIMESTAMP_S, _MS and _NS; it goes
                        # through TIMESTAMP.
                        expressions.setdefault(
                            name, f'CAST(CAST({{}} AS TIMESTAMP) AS {target[name]})',
                        )
                keys = [
                    names[table.column_names.index(k)] if k in table.column_names else clean(k)
                    for k in (unique_constraints or [])
                ]
                if method == UNIQUE_CONFLICT_METHOD_UPDATE:
                    _raise_on_duplicate_keys(renamed, keys)

                view = f'mage_export_{uuid.uuid4().hex}'
                null_keys = None
                if method and keys:
                    # A NULL key never conflicts, but DuckDB's ON CONFLICT DO UPDATE keeps
                    # only one of several rows with a NULL key. Those rows are inserted
                    # without ON CONFLICT.
                    complete = functools.reduce(
                        pc.and_kleene, [pc.is_valid(renamed[k]) for k in keys],
                    )
                    null_keys = renamed.filter(pc.invert(complete))
                    renamed = renamed.filter(complete)
                self.conn.register(view, _in_row_groups(renamed))
                try:
                    select = ', '.join(
                        f'{expressions[n].format(_quote(n))} AS {_quote(n)}'
                        if n in expressions else _quote(n)
                        for n in names
                    )
                    if create:
                        described = self.conn.execute(
                            f'DESCRIBE SELECT {select} FROM {view}',
                        ).fetchall()
                        definitions = [
                            f'{_quote(name)} {(overwrite_types or {}).get(name, kind)}'
                            for name, kind, *_ in described
                        ]
                        if keys:
                            definitions.append(
                                'UNIQUE ({})'.format(', '.join(_quote(k) for k in keys)),
                            )
                        self.conn.execute(
                            f'CREATE TABLE {full_table_name} ({", ".join(definitions)})',
                        )
                    command = f'INSERT INTO {full_table_name} BY NAME SELECT {select} FROM {view}'
                    if method:
                        command += ' ON CONFLICT ({})'.format(', '.join(_quote(k) for k in keys))
                        if method == UNIQUE_CONFLICT_METHOD_UPDATE:
                            updates = ', '.join(
                                f'{_quote(n)} = EXCLUDED.{_quote(n)}'
                                for n in names if n not in keys
                            )
                            command += f' DO UPDATE SET {updates}' if updates else ' DO NOTHING'
                        else:
                            command += ' DO NOTHING'
                    if lazy is not None:
                        self.conn.unregister(view)
                        self.conn.register(view, _lazy_reader(lazy, renamed.schema))
                    self.conn.execute(command)
                    if null_keys is not None and null_keys.num_rows:
                        self.conn.unregister(view)
                        self.conn.register(view, null_keys)
                        self.conn.execute(
                            f'INSERT INTO {full_table_name} BY NAME SELECT {select} FROM {view}',
                        )
                finally:
                    try:
                        self.conn.unregister(view)
                    except duckdb.TransactionException:
                        # DuckDB 2 refuses it in an aborted transaction, which replaced the
                        # export's own error (a duplicate key) with "transaction is aborted".
                        # The ROLLBACK below ends the transaction; the view goes after it.
                        pass
                self.conn.execute('COMMIT')
            except Exception:
                self.conn.execute('ROLLBACK')
                if view is not None:
                    try:
                        self.conn.unregister(view)
                    except duckdb.Error:
                        pass
                raise

        if verbose:
            with self.printer.print_msg(f'Exporting data to {full_table_name}'):
                __process()
        else:
            __process()

    def _table_column_types(self, schema_name: str, table_name: str) -> Dict[str, str]:
        rows = self.conn.execute(
            'SELECT column_name, data_type FROM information_schema.columns '
            'WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position',
            [schema_name, table_name],
        ).fetchall()
        return dict(rows)

    def upload_dataframe(
        self,
        cursor,
        df: DataFrame,
        db_dtypes: List[str],
        dtypes: List[str],
        full_table_name: str,
        buffer: Union[IO, None] = None,
        **kwargs,
    ) -> None:
        sql = f'INSERT INTO {full_table_name} SELECT * FROM df'
        cursor.execute(sql)

    def get_type(self, column: Series, dtype: str) -> str:
        if dtype in (
            PandasTypes.MIXED,
            PandasTypes.UNKNOWN_ARRAY,
            PandasTypes.COMPLEX,
        ):
            return 'TEXT'
        elif dtype in (PandasTypes.DATETIME, PandasTypes.DATETIME64):
            try:
                if column.dt.tz:
                    return 'TIMESTAMP'
            except AttributeError:
                pass
            return 'TIMESTAMP'
        elif dtype == PandasTypes.TIME:
            try:
                if column.dt.tz:
                    return 'TIME'
            except AttributeError:
                pass
            return 'TIME'
        elif dtype == PandasTypes.DATE:
            return 'DATE'
        elif dtype == PandasTypes.STRING:
            return 'TEXT'
        elif dtype == PandasTypes.CATEGORICAL:
            return 'TEXT'
        elif dtype == PandasTypes.BYTES:
            return 'VARBINARY(255)'
        elif dtype in (PandasTypes.FLOATING, PandasTypes.DECIMAL, PandasTypes.MIXED_INTEGER_FLOAT):
            return 'DECIMAL'
        elif dtype == PandasTypes.INTEGER:
            # Every width mapped to the same type, and numpy 2 raises OverflowError
            # when narrowing a Python int that does not fit.
            return 'BIGINT'
        elif dtype == PandasTypes.BOOLEAN:
            return 'CHAR(52)'
        elif dtype in (PandasTypes.TIMEDELTA, PandasTypes.TIMEDELTA64, PandasTypes.PERIOD):
            return 'BIGINT'
        elif dtype == PandasTypes.EMPTY:
            return 'CHAR(255)'
        else:
            print(f'Invalid datatype provided: {dtype}')

        return 'CHAR(255)'


def _nullable_integer_frame(names: List[str], kinds: List[str], rows: List[tuple]) -> DataFrame:
    """
    A frame of rows as pandas.read_sql builds it from a DBAPI cursor, except that integer
    columns stay integers: nullable Int64 or UInt64, and Python ints for HUGEINT and UHUGEINT.
    """
    frame = pd.DataFrame.from_records(rows, columns=names, coerce_float=True)
    for position, kind in enumerate(kinds):
        if kind in INTEGER_TYPES:
            frame.isetitem(position, pd.array(
                [row[position] for row in rows],
                dtype='UInt64' if kind.startswith('U') else 'Int64',
            ))
        elif kind in ('HUGEINT', 'UHUGEINT'):
            frame.isetitem(position, pd.Series(
                [row[position] for row in rows], index=frame.index, dtype=object,
            ))
        elif kind == 'TIMESTAMP WITH TIME ZONE':
            # DuckDB's rows are in the session zone, the host's own by default; read_sql and
            # the Arrow paths give UTC (L-191).
            frame.isetitem(position, pd.to_datetime(frame.iloc[:, position], utc=True))
    return frame


def _zoned_timestamps_in_utc(table: pa.Table) -> pa.Table:
    """Mark zoned timestamps as UTC. The instants do not change, only the display zone."""
    fields = [
        field.with_type(pa.timestamp(field.type.unit, 'UTC'))
        if pa.types.is_timestamp(field.type) and field.type.tz is not None
        else field
        for field in table.schema
    ]
    return table.cast(pa.schema(fields, metadata=table.schema.metadata))


TIMESTAMP_TYPES = {
    's': 'TIMESTAMP_S', 'ms': 'TIMESTAMP_MS', 'us': 'TIMESTAMP', 'ns': 'TIMESTAMP_NS',
}
POLARS_INTERVAL_FIELDS = {'months': pl.Int32, 'days': pl.Int32, 'nanoseconds': pl.Int64}
INTERVAL_STRUCT = pa.struct([
    ('months', pa.int32()), ('days', pa.int32()), ('nanoseconds', pa.int64()),
])


def _intervals_for_polars(table: pa.Table) -> pa.Table:
    """
    Polars cannot import Arrow's month_day_nano_interval, the type of DuckDB INTERVAL
    columns. Intervals without months become exact nanosecond durations; months have no
    fixed length, so a column with months becomes a struct of months, days and
    nanoseconds.
    """
    for index, field in enumerate(table.schema):
        if not pa.types.is_interval(field.type):
            continue
        values = table.column(index).to_pylist()
        if all(v is None or v.months == 0 for v in values):
            column = pa.array(
                [None if v is None else v.days * 86_400 * 10**9 + v.nanoseconds for v in values],
                type=pa.duration('ns'),
            )
        else:
            column = pa.array(
                [None if v is None else dict(months=v.months, days=v.days,
                                             nanoseconds=v.nanoseconds) for v in values],
                type=INTERVAL_STRUCT,
            )
        table = table.set_column(index, field.name, column)
    return table


# DuckDB's integer types that fit 64 bits.
INTEGER_TYPES = {
    'TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT',
    'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT',
}


def _quote(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _conflict_method(method: Union[str, None]) -> Union[str, None]:
    if method is None:
        return None
    normalized = str(method).upper()
    if normalized not in (UNIQUE_CONFLICT_METHOD_UPDATE, UNIQUE_CONFLICT_METHOD_IGNORE):
        raise ValueError(
            f'unique_conflict_method must be {UNIQUE_CONFLICT_METHOD_UPDATE} or '
            f'{UNIQUE_CONFLICT_METHOD_IGNORE}, not {method!r}',
        )
    return normalized


def _raise_on_duplicate_keys(table: pa.Table, keys: List[str]) -> None:
    if not keys:
        return
    frame = pl.from_arrow(table.select(keys))
    if not isinstance(frame, pl.DataFrame):
        frame = frame.to_frame()
    frame = frame.drop_nulls()
    duplicated = frame.filter(frame.is_duplicated()).unique(maintain_order=True)
    if duplicated.height:
        raise ValueError(
            f'{duplicated.height} keys appear more than once in the rows to export, and '
            'UPDATE would keep one of them silently. Examples: '
            f'{duplicated.head(5).rows()}',
        )


def _is_json_value(value: Any) -> bool:
    return isinstance(value, dict) or (
        isinstance(value, (list, tuple)) and any(isinstance(v, (dict, list, tuple)) for v in value)
    )


# The rows of a DuckDB row group. DuckDB 1.5 reads an Arrow table with one thread for each
# batch, and a Polars frame is one batch: 6 million rows took 4.5 s, and 0.55 s in batches of
# this size (F-03). DuckDB 2 splits them itself.
ROW_GROUP_ROWS = 122_880


def _in_row_groups(table: pa.Table) -> pa.Table:
    batches = table.to_batches(max_chunksize=ROW_GROUP_ROWS)
    return pa.Table.from_batches(batches, table.schema) if batches else table


def _lazy_reader(frame: pl.LazyFrame, schema: pa.Schema) -> pa.RecordBatchReader:
    """The query's rows in order, computed as DuckDB reads them; its columns by position."""
    def batches():
        for part in frame.collect_batches(chunk_size=ROW_GROUP_ROWS, maintain_order=True):
            table = duckdb_arrow(part)[0].rename_columns(schema.names)
            if table.schema != schema:
                table = table.cast(schema)
            yield from table.to_batches(max_chunksize=ROW_GROUP_ROWS)

    return pa.RecordBatchReader.from_batches(schema, batches())


def duckdb_arrow(frame: Any) -> Tuple[pa.Table, Dict[str, str]]:
    """
    An Arrow table DuckDB reads with exact types, and the SQL expression, with {} for the
    column, that gives the DuckDB value of columns Arrow cannot type: JSON for dicts and
    nested values, UUID for UUID objects, HUGEINT and UHUGEINT for Polars 128-bit
    integers, INTERVAL for the struct a Polars load gives intervals with months.
    """
    if isinstance(frame, pa.Table):
        return frame, {}
    if isinstance(frame, pl.DataFrame):
        objects = [c for c, t in frame.schema.items() if t == pl.Object]
        if objects:
            raise ValueError(f'Polars Object columns cannot be exported: {objects}')
        # Arrow has no 128-bit integers; these go as text and are cast in DuckDB.
        wide = {c: t for c, t in frame.schema.items() if t in (pl.Int128, pl.UInt128)}
        types = {
            c: 'CAST({} AS UHUGEINT)' if t == pl.UInt128 else 'CAST({} AS HUGEINT)'
            for c, t in wide.items()
        }
        if wide:
            frame = frame.with_columns(pl.col(list(wide)).cast(pl.String))
        for column, dtype in frame.schema.items():
            if dtype == pl.Struct(POLARS_INTERVAL_FIELDS):
                # The struct a Polars load gives DuckDB intervals with months.
                types[column] = (
                    'to_months({0}.months) + to_days({0}.days) '
                    '+ to_microseconds({0}.nanoseconds // 1000)'
                )
        return frame.to_arrow(), types

    types = {}
    columns = {}
    for name in frame.columns:
        series = frame[name]
        if isinstance(series.dtype, pd.ArrowDtype):
            # pyarrow-backed columns go as they are; some, such as intervals, have no
            # NumPy equivalent for the checks below.
            columns[name] = series.array.__arrow_array__()
            continue
        if isinstance(series.dtype, pd.CategoricalDtype):
            series = series.astype(str).where(series.notna(), None)
        if pd.api.types.is_object_dtype(series.dtype):
            values = [None if v is None or v is pd.NA or (isinstance(v, float) and v != v)
                      else v for v in series.tolist()]
            present = [v for v in values if v is not None]
            if present and any(_is_json_value(v) for v in present):
                columns[name] = pa.array(
                    [None if v is None
                     else json.dumps(v, default=encode_complex, ensure_ascii=False)
                     for v in values],
                    pa.string(),
                )
                types[str(name)] = 'CAST({} AS JSON)'
                continue
            if present and all(isinstance(v, uuid.UUID) for v in present):
                columns[name] = pa.array([None if v is None else str(v) for v in values])
                types[str(name)] = 'CAST({} AS UUID)'
                continue
            try:
                columns[name] = pa.array(values)
            except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
                columns[name] = pa.array(
                    [None if v is None else str(v) for v in values], pa.string(),
                )
            continue
        # NaN in a NumPy float column is pandas' missing value marker and becomes NULL.
        columns[name] = pa.Array.from_pandas(series)
    # Built from the arrays directly: a pandas frame would turn date32 into datetime64.
    return pa.table(
        [columns[name] for name in frame.columns],
        names=[str(name) for name in frame.columns],
    ), types
