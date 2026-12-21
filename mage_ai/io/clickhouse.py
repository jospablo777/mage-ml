import uuid
from typing import Dict, List, Optional, Union

import clickhouse_connect
from pandas import DataFrame, Series

from mage_ai.io import clickhouse_types
from mage_ai.io.base import (
    QUERY_ROW_LIMIT,
    BaseSQLDatabase,
    ExportWritePolicy,
    checks_row_limit,
    shown_query,
)
from mage_ai.io.config import BaseConfigLoader, ConfigKey
from mage_ai.io.constants import (
    UNIQUE_CONFLICT_METHOD_IGNORE,
    UNIQUE_CONFLICT_METHOD_UPDATE,
)
from mage_ai.io.export_utils import to_pandas_frame

# Tables keep their data on disk. Memory, used before, lost it when ClickHouse restarted.
TABLE_ENGINE = 'MergeTree ORDER BY tuple()'
# The comment on a view a compiled chain made (block/plans.py); other views are the user's.
CHAIN_VIEW_COMMENT = 'MageML compiled chain view'
# How clickhouse-connect returns datetime columns (ClickHouse.__init__).
TZ_MODE = 'schema'


def connection_hint(error: str, settings: Dict) -> Optional[str]:
    """
    What to change in a profile when ClickHouse could not be reached (CH-6):
    clickhouse-connect's "Max retries exceeded ... Connection refused" or "SSL:
    WRONG_VERSION_NUMBER" did not name the setting. None for other errors.
    """
    host = settings.get('host') or 'localhost'
    port = settings.get('port')
    https = str(settings.get('interface') or '').lower() == 'https' or bool(
        settings.get('secure'))
    where = f'{host}:{port}' if port else host
    # OpenSSL's words for an answer that is not TLS: macOS's and OpenSSL 3's on Linux.
    if any(words in error for words in (
            'WRONG_VERSION_NUMBER', 'wrong version number', 'record layer failure',
            'packet length too long')):
        return (
            f'{where} answers plain HTTP, not HTTPS: set CLICKHOUSE_INTERFACE to http, or use '
            "the server's HTTPS port (8443 by default)"
        )
    if 'NameResolutionError' in error or 'nodename nor servname' in error or \
            'Name or service not known' in error:
        return f'{host} is not a known host: check CLICKHOUSE_HOST'
    if 'Connection refused' in error or 'NewConnectionError' in error:
        return (
            f'Nothing answers on {where}: MageML talks to ClickHouse over HTTP, on port 8123 '
            '(8443 with CLICKHOUSE_INTERFACE https); 9000 and 9440 are the native protocol\'s, '
            'which it does not use'
        )
    if not https and ('RemoteDisconnected' in error or 'Connection reset' in error
                      or 'plain HTTP request was sent to HTTPS port' in error):
        return (
            f'{where} closed the connection: if it is an HTTPS port, set '
            'CLICKHOUSE_INTERFACE to https'
        )
    return None


class ClickHouse(BaseSQLDatabase):
    """
    Handles data transfer between a ClickHouse data warehouse and the Mage app.
    """
    def __init__(self, **kwargs) -> None:
        """
        Initializes settings for connecting to a ClickHouse warehouse.

        To authenticate (and authorize) access to a ClickHouse warehouse,
        credentials, i.e., username and password, must be provided.

        All keyword arguments will be passed to the ClickHouse client.
        """
        if kwargs.get('verbose') is not None:
            kwargs.pop('verbose')
        super().__init__(verbose=kwargs.get('verbose', True))
        self.database = kwargs.get('database', 'default')
        # Datetime columns come back as the table defines them: zoned when the column has a
        # zone, UTC included, and naive when it has none. clickhouse-connect's default,
        # naive_utc, dropped the zone of UTC columns only.
        kwargs.setdefault('tz_mode', TZ_MODE)
        with self.printer.print_msg('Connecting to ClickHouse'):
            try:
                self.client = clickhouse_connect.get_client(**kwargs)
            except Exception as error:
                # The same error with what to change before its text; any other as it is.
                hint = connection_hint(str(error), kwargs)
                if hint is None:
                    raise
                raise type(error)(f'{hint} ({error})') from error

    @classmethod
    def with_config(cls, config: BaseConfigLoader) -> 'ClickHouse':
        """
        Initializes ClickHouse client from configuration loader

        Args:
            config (BaseConfigLoader): Configuration loader object
        """
        if ConfigKey.CLICKHOUSE_HOST not in config:
            raise ValueError(
                'No valid configuration settings found for ClickHouse. '
                'You must specify host.'
            )
        return cls(
            database=config[ConfigKey.CLICKHOUSE_DATABASE],
            host=config[ConfigKey.CLICKHOUSE_HOST],
            interface=config[ConfigKey.CLICKHOUSE_INTERFACE],
            password=config[ConfigKey.CLICKHOUSE_PASSWORD],
            port=config[ConfigKey.CLICKHOUSE_PORT],
            username=config[ConfigKey.CLICKHOUSE_USERNAME],
        )

    def default_database(self) -> str:
        return self.database

    def execute(self, command_string: str, **kwargs) -> None:
        """
        Sends command to the connected ClickHouse warehouse.

        Args:
            command_string (str): Command to execute on the ClickHouse warehouse.
            **kwargs: Additional arguments to pass to command, such as configurations
        """
        with self.printer.print_msg(f'Executing query \'{shown_query(command_string)}\''):
            command_string = self._clean_query(command_string)
            self.client.command(command_string, **kwargs)

    def execute_query(
        self,
        query: str,
        parameters: Dict = None,
        **kwargs,
    ) -> DataFrame:
        """
        Sends query to the connected ClickHouse warehouse.

        Args:
            query (str): Query to execute on the ClickHouse warehouse.
            **kwargs: Additional arguments to pass to query, such as query configurations
        """
        query = self._clean_query(query)
        with self.printer.print_msg(f'Executing query \'{shown_query(query)}\''):
            result = self.client.query_df(query, parameters=parameters)

        return result

    def execute_query_raw(self, query: str, **kwargs) -> None:
        return self.client.command(query)

    def execute_queries(
        self,
        queries: List[str],
        query_variables: List[Dict] = None,
        fetch_query_at_indexes: List[bool] = None,
        **kwargs,
    ) -> List:
        results = []

        for idx, query in enumerate(queries):
            parameters = query_variables[idx] \
                        if query_variables and idx < len(query_variables) \
                        else {}
            query = self._clean_query(query)

            if fetch_query_at_indexes and idx < len(fetch_query_at_indexes) and \
                    fetch_query_at_indexes[idx]:
                result = self.client.query_df(query, parameters=parameters)
            else:
                result = self.client.command(query, parameters=parameters)

            results.append(result)

        return results

    @checks_row_limit
    def load(
        self,
        query_string: str,
        limit: int = QUERY_ROW_LIMIT,
        display_query: Union[str, None] = None,
        verbose: bool = True,
        **kwargs,
    ) -> DataFrame:
        """
        Loads data from ClickHouse into a Pandas data frame based on the query given.
        This will fail if the query returns no data from the database. When a select query
        is provided, this function will load at maximum 10,000,000 rows of data. To operate on more
        data, consider performing data transformations in warehouse.

        Args:
            query_string (str): Query to fetch a table or subset of a table.
            limit (int, Optional): The number of rows to limit the loaded dataframe to. Defaults to
                                    10,000,000.
            **kwargs: Additional arguments to pass to query, such as query configurations

        Returns:
            DataFrame: Data frame associated with the given query.
        """

        print_message = 'Loading data'
        if verbose:
            print_message += ' with query'

            if display_query:
                for line in shown_query(display_query).split('\n'):
                    print_message += f'\n{line}'
            else:
                print_message += f'\n{shown_query(query_string)}'

        query_string = self._clean_query(query_string)

        with self.printer.print_msg(print_message):
            query = self._enforce_limit(query_string, limit)
            frame = self._query_frame(query, **kwargs)
            if len(frame.columns) == 0:
                # clickhouse-connect returns an empty result without its columns; DESCRIBE
                # names them.
                described = self.client.query(f'DESCRIBE ({query})')
                frame = DataFrame(columns=[row[0] for row in described.result_rows])
            return frame

    def _query_frame(self, query: str, **kwargs) -> DataFrame:
        """
        The query's rows through Arrow when each column's type converts to what query_df
        makes, 12 times faster on a million rows; else through query_df (clickhouse_arrow).
        """
        from mage_ai.io import clickhouse_arrow

        if set(kwargs) - {'parameters', 'settings'}:
            return self.client.query_df(query, **kwargs)
        try:
            described = self.client.query(
                f'DESCRIBE ({query})', parameters=kwargs.get('parameters'),
            ).result_rows
        except Exception:
            return self.client.query_df(query, **kwargs)
        convert = clickhouse_arrow.converters([(row[0], row[1]) for row in described])
        if convert is None:
            return self.client.query_df(query, **kwargs)
        return clickhouse_arrow.frame(self.client.query_arrow(query, **kwargs), convert)

    def get_type(self, column: Series, dtype: str = None) -> str:
        return clickhouse_types.nullable(clickhouse_types.column_type(column))

    def build_create_table_command(
        self,
        df: DataFrame,
        table_name: str,
        database: str,
        overwrite_types: Dict = None,
        **kwargs,
    ):
        """
        CREATE TABLE for a frame. Tables used the Memory engine, which keeps data in RAM
        only, so a restart of ClickHouse emptied them; they use MergeTree. IF NOT EXISTS:
        exports that found no table at once each ran CREATE TABLE, and every one but the
        first failed with TABLE_ALREADY_EXISTS (L-222); the others append to its table.
        """
        keys = list(kwargs.get('unique_constraints') or [])
        db_dtypes = {
            # Sort key columns cannot be Nullable.
            column: (clickhouse_types.column_type(df[column]) if column in keys
                     else self.get_type(df[column]))
            for column in df.columns
        }
        for column, column_type in (overwrite_types or {}).items():
            if column in db_dtypes:
                db_dtypes[column] = column_type
        fields = [
            f'{clickhouse_types.quote(column)} {column_type}'
            for column, column_type in db_dtypes.items()
        ]
        # if_not_exists=False for if_exists='fail': a plain CREATE, so the second of two
        # exports at once fails instead of writing too (I-1110).
        create = ('CREATE TABLE IF NOT EXISTS' if kwargs.get('if_not_exists', True)
                  else 'CREATE TABLE')
        engine = TABLE_ENGINE
        if keys:
            # A table written by key keeps one row per key (CH-G3).
            engine = 'ReplacingMergeTree ORDER BY (' + ', '.join(
                clickhouse_types.quote(key) for key in keys) + ')'
        return (
            f'{create} {self._full_name(database, table_name)} ('
            + ', '.join(fields)
            + f') ENGINE = {engine}'
        )

    def _full_name(self, database: str, table_name: str) -> str:
        return f'{clickhouse_types.quote(database)}.{clickhouse_types.quote(table_name)}'

    def _engine_and_comment(self, database: str, name: str):
        rows = self.client.query(
            'SELECT engine, comment FROM system.tables WHERE database = {database:String} '
            'AND name = {name:String}',
            parameters=dict(database=database, name=name),
        ).result_rows
        return tuple(rows[0]) if rows else (None, None)

    def create_view(self, database: Optional[str], name: str, query_string: str) -> None:
        """
        Makes the name a view of the query, in place of a table of the name: a compiled
        chain's intermediate block (block/plans.py), which ClickHouse plans with the block
        that reads it.
        """
        database = database or self.default_database()
        full_name = self._full_name(database, name)
        query = query_string.strip().rstrip(';').rstrip()
        engine, _ = self._engine_and_comment(database, name)
        self.client.command(f'CREATE DATABASE IF NOT EXISTS {clickhouse_types.quote(database)}')
        if engine is not None and engine != 'View':
            self.client.command(f'DROP TABLE {full_name}')
        # In parentheses: after a bare query, COMMENT reads as a table alias.
        self.client.command(
            f'CREATE OR REPLACE VIEW {full_name} AS (\n{query}\n) '
            f"COMMENT '{CHAIN_VIEW_COMMENT}'",
        )

    def drop_view(self, database: Optional[str], name: str) -> None:
        """
        Drops the compiled chain view of the name, so a block that ran as a view writes its
        table again. A view the user made is left alone.
        """
        database = database or self.default_database()
        if self._engine_and_comment(database, name) == ('View', CHAIN_VIEW_COMMENT):
            self.client.command(f'DROP VIEW {self._full_name(database, name)}')

    def _insert(self, df: DataFrame, database: str, table_name: str) -> None:
        """The frame's rows into the table: plain columns as Arrow (CH-P1), else insert_df."""
        from mage_ai.io import clickhouse_arrow

        column_types = self._column_types(database, table_name)
        table = clickhouse_arrow.arrow_table(df, column_types)
        if table is not None:
            self.client.insert_arrow(table_name, table, database=database)
            return
        frame = df.copy(deep=False)
        for column in frame.columns:
            frame[column] = clickhouse_types.values_for_insert(
                frame[column], column_types.get(str(column)),
            )
        self.client.insert_df(table=table_name, df=frame, database=database)

    @staticmethod
    def _upsert(unique_conflict_method, unique_constraints, query_string):
        """(key columns, UPDATE or IGNORE) for a write by key, or ([], None)."""
        keys = [str(key) for key in (unique_constraints or [])]
        if unique_conflict_method is None and not keys:
            return [], None
        method = str(unique_conflict_method or '').strip().upper()
        if method not in (UNIQUE_CONFLICT_METHOD_UPDATE, UNIQUE_CONFLICT_METHOD_IGNORE):
            raise ValueError(
                'unique_conflict_method must be UPDATE or IGNORE, '
                f'got {unique_conflict_method!r}.')
        if not keys:
            raise ValueError(f'unique_conflict_method {method} needs unique_constraints, '
                             'the columns of the key.')
        if query_string:
            raise ValueError('A write by key (unique_constraints) takes a frame, not a query.')
        return keys, method

    def _write_by_key(self, df: DataFrame, database: str, table_name: str,
                      keys: List[str], method: str) -> None:
        """
        UPDATE: the table's rows of the frame's keys are deleted, then the frame's rows go in.
        IGNORE: the frame's rows of keys the table does not have go in. Through a staging
        table of the table's columns, dropped after.
        """
        missing = [key for key in keys if key not in df.columns]
        if missing:
            raise ValueError(f'The frame has no column {", ".join(missing)} of the key.')
        if df[keys].isna().any().any():
            raise ValueError(f'A key ({", ".join(keys)}) cannot be null.')
        df = df.drop_duplicates(
            subset=keys, keep='last' if method == UNIQUE_CONFLICT_METHOD_UPDATE else 'first')
        target = self._full_name(database, table_name)
        staging_name = f'{table_name}__mage_upsert_{uuid.uuid4().hex[:12]}'
        staging = self._full_name(database, staging_name)
        key_list = ', '.join(clickhouse_types.quote(key) for key in keys)
        columns = ', '.join(clickhouse_types.quote(column) for column in df.columns)
        self.client.command(f'CREATE TABLE {staging} AS {target}')
        try:
            self._insert(df, database, staging_name)
            if method == UNIQUE_CONFLICT_METHOD_UPDATE:
                self.client.command(
                    f'DELETE FROM {target} WHERE ({key_list}) IN '
                    f'(SELECT {key_list} FROM {staging})')
                self.client.command(
                    f'INSERT INTO {target} ({columns}) SELECT {columns} FROM {staging}')
            else:
                self.client.command(
                    f'INSERT INTO {target} ({columns}) SELECT {columns} FROM {staging} '
                    f'WHERE ({key_list}) NOT IN (SELECT {key_list} FROM {target})')
        finally:
            self.client.command(f'DROP TABLE IF EXISTS {staging}')

    def _swap_in(self, staging: str, target: str) -> None:
        """
        Puts the staging table in place of the target at once and drops the old rows.
        EXCHANGE TABLES needs an Atomic database (ClickHouse's default); elsewhere the target
        is dropped and the staging table renamed to it.
        """
        try:
            self.client.command(f'EXCHANGE TABLES {staging} AND {target}')
        except Exception:
            self.client.command(f'DROP TABLE IF EXISTS {target}')
            self.client.command(f'RENAME TABLE {staging} TO {target}')
            return
        self.client.command(f'DROP TABLE IF EXISTS {staging}')

    def _column_types(self, database: str, table_name: str) -> Dict[str, str]:
        rows = self.client.query(
            'SELECT name, type FROM system.columns WHERE database = {database:String} '
            'AND table = {table:String}',
            parameters=dict(database=database, table=table_name),
        ).result_rows
        return dict(rows)

    def export(
        self,
        df: DataFrame,
        table_name: str = None,
        database: str = None,
        if_exists: str = 'append',
        index: bool = False,
        query_string: Union[str, None] = None,
        create_table_statement: Union[str, None] = None,
        verbose: bool = True,
        overwrite_types: Dict = None,
        unique_conflict_method: str = None,
        unique_constraints: List[str] = None,
        **kwargs,
    ) -> None:
        """
        Exports a Pandas data frame to a ClickHouse warehouse based on the table name.

        With unique_constraints and unique_conflict_method, rows are written by key: UPDATE
        replaces the rows whose key is in the frame, IGNORE keeps them and adds the others;
        within the frame the last row of a key wins (UPDATE) or the first (IGNORE). A table
        made for it is a ReplacingMergeTree ordered by the key.
        If table doesn't exist, the table is automatically created.

        Args:
            df (DataFrame): Data frame to export
            table_name (str): Name of the table to export data to (excluding database).
            If this table exists, the table schema must match the data frame schema.
            If this table doesn't exist, query_string must be specified to create the new table.
            database (str): Name of the database in which the table is located.
            if_exists (str, optional): Specifies export policy if table exists. Either
                - `'fail'`: throw an error.
                - `'replace'`: drops existing table and creates new table of same name.
                - `'append'`: appends data frame to existing table. In this case the schema must
                                match the original table.
            Defaults to `'append'`.
            **kwargs: Additional arguments to pass to writer
        """
        df = to_pandas_frame(df)
        if table_name is None:
            raise Exception('Please provide a table_name argument in the export method.')
        keys, method = self._upsert(unique_conflict_method, unique_constraints, query_string)
        if database is None:
            database = self.default_database()

        if type(df) is dict:
            df = DataFrame([df])
        elif type(df) is list:
            df = DataFrame(df)

        target_name = table_name
        full_name = self._full_name(database, table_name)
        staging = []

        def __process():
            nonlocal table_name, full_name
            table_exists = bool(self.client.command(f'EXISTS TABLE {full_name}'))
            should_create_table = not table_exists
            replacing = None

            if table_exists:
                if ExportWritePolicy.FAIL == if_exists:
                    raise ValueError(
                        f'Table \'{table_name}\' already'
                        f' exists in database {database}.',
                    )
                elif ExportWritePolicy.REPLACE == if_exists:
                    if create_table_statement:
                        # The statement names the table: it is made in its place.
                        self.client.command(f'DROP TABLE IF EXISTS {full_name}')
                    else:
                        # Written to a staging table, then swapped in: the table was
                        # dropped first, so readers found none and a failed insert left it
                        # empty (CH-B4).
                        replacing = full_name
                        table_name = f'{target_name}__mage_replace_{uuid.uuid4().hex[:12]}'
                        full_name = self._full_name(database, table_name)
                        staging.append(full_name)
                    should_create_table = True

            if query_string:
                self.client.command(f'USE {clickhouse_types.quote(database)}')

                if should_create_table:
                    with self.printer.print_msg(
                           f'Creating a new table: {database}.{table_name}'):
                        # A plain CREATE for if_exists='fail' (I-1110).
                        create = ('CREATE TABLE' if ExportWritePolicy.FAIL == if_exists
                                  else 'CREATE TABLE IF NOT EXISTS')
                        self.client.command(f"""
{create} {full_name} ENGINE = {TABLE_ENGINE} EMPTY AS
{query_string}
""")

                columns = ''
                if not should_create_table:
                    # By column name: by position, a query whose columns came in another
                    # order wrote values into the wrong columns of the existing table.
                    described = self.client.query(f'DESCRIBE ({query_string})')
                    columns = '(' + ', '.join(
                        clickhouse_types.quote(row[0]) for row in described.result_rows
                    ) + ')'
                self.client.command(f"""
INSERT INTO {full_name} {columns}
{query_string}
""")
            else:
                if should_create_table:
                    create_table_stmt = create_table_statement
                    if not create_table_stmt:
                        create_table_stmt = self.build_create_table_command(
                            df=df,
                            table_name=table_name,
                            database=database,
                            overwrite_types=overwrite_types,
                            if_not_exists=ExportWritePolicy.FAIL != if_exists,
                            unique_constraints=keys,
                        )
                    with self.printer.print_msg(
                           f'Creating a new table: {create_table_stmt}'):
                        self.client.command(create_table_stmt)

                if keys and not should_create_table:
                    # Rows by key into a table that has rows (CH-G3).
                    self._write_by_key(df, database, table_name, keys, method)
                else:
                    if keys:
                        df_unique = df.drop_duplicates(
                            subset=keys,
                            keep='last' if method == UNIQUE_CONFLICT_METHOD_UPDATE else 'first',
                        )
                    self._insert(df_unique if keys else df, database, table_name)

            if replacing:
                self._swap_in(full_name, replacing)

        def __process_or_clean():
            try:
                __process()
            except Exception:
                # A failed replace leaves the table as it was, without its staging table.
                for name in staging:
                    try:
                        self.client.command(f'DROP TABLE IF EXISTS {name}')
                    except Exception:
                        pass
                raise

        if verbose:
            with self.printer.print_msg(
                    f'Exporting data to table \'{database}.{target_name}\''):
                __process_or_clean()
        else:
            __process_or_clean()
