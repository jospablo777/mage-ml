import io
import json
import os
import struct
from datetime import datetime, timedelta, timezone
from typing import IO, Any, List, Union

import numpy as np
import pandas as pd
import polars as pl
import simplejson
from pandas import DataFrame, Series
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

from mage_ai.io.base import QUERY_ROW_LIMIT, ExportWritePolicy, shown_query
from mage_ai.io.config import BaseConfigLoader, ConfigKey
from mage_ai.io.constants import UNIQUE_CONFLICT_METHOD_UPDATE
from mage_ai.io.export_utils import PandasTypes, infer_dtypes, insert_rows
from mage_ai.io.sql import BaseSQL
from mage_ai.shared.hash import extract
from mage_ai.shared.parsers import encode_complex

# MSSQL_DRIVER values that connect with pymssql, whose wheels carry FreeTDS: no ODBC driver
# to install. It is the default, and exported services use it (pipeline_services/runtime/sql.py).
PYMSSQL_DRIVERS = ('pymssql', 'freetds')


def odbc_driver_installed(driver: str) -> bool:
    """Whether pyodbc is installed and lists the ODBC driver."""
    try:
        import pyodbc
    except ImportError:
        return False
    try:
        return driver in pyodbc.drivers()
    except Exception:
        return False

MERGE_TABLE_SQL = '''MERGE {table_name} AS t
USING (VALUES
    ({values_placeholder})
) s({columns})
ON {on_clause}
WHEN NOT MATCHED THEN
    INSERT ({insert})
    VALUES ({values})
WHEN MATCHED THEN UPDATE SET
    {update}
;
'''



def _unicode_literal(text: str) -> str:
    return "N'" + text.replace("'", "''") + "'"


def _object_name(schema_name: str, table_name: str) -> str:
    """OBJECT_ID's argument for schema.table, each part in brackets."""
    def bracket(part):
        return '[' + str(part).replace(']', ']]') + ']'

    return _unicode_literal(f'{bracket(schema_name)}.{bracket(table_name)}')


class MSSQL(BaseSQL):
    # pymssql and pyodbc start with autocommit off: see BaseSQL.commit_on_exit (I-1080).
    commit_on_exit = True

    def __init__(
        self,
        database: str,
        host: str,
        password: str,
        user: str,
        authentication: str = None,
        schema: str = None,
        port: int = 1433,
        verbose: bool = True,
        **kwargs,
    ) -> None:
        super().__init__(
            authentication=authentication,
            database=database,
            server=host,
            user=user,
            password=password,
            schema=schema,
            port=port,
            verbose=verbose,
            **kwargs,
        )

    @property
    def uses_pymssql(self) -> bool:
        """
        Whether the client connects with pymssql (FreeTDS): unless MSSQL_DRIVER names an ODBC
        driver that is installed, with pyodbc. A profile naming an ODBC driver that is not
        installed connects with pymssql, saying so: the image has no ODBC driver.
        """
        known = getattr(self, '_uses_pymssql', None)
        if known is not None:
            return known
        settings = getattr(self, 'settings', None)
        if settings is None:
            return True
        driver = str(settings.get('driver') or '').strip()
        uses = not driver or driver.lower() in PYMSSQL_DRIVERS
        if not uses and not odbc_driver_installed(driver):
            uses = True
            print(
                f'MSSQL_DRIVER {driver} is not installed: connecting with pymssql (FreeTDS), '
                'which needs no ODBC driver. Set MSSQL_DRIVER: pymssql to leave this out, or '
                'install pyodbc (mage-ml[mssql-odbc]) and the driver to use it.'
            )
        self._uses_pymssql = uses
        return uses

    @property
    def placeholder(self) -> str:
        """A parameter in a statement: pyodbc takes ?, pymssql %s."""
        return '%s' if self.uses_pymssql else '?'

    def _port(self):
        """
        The port to connect to, unless the server names one (host,1444) or a named instance
        (host\\SQLEXPRESS), which finds its port through SQL Server Browser.
        """
        server = str(self.settings.get('server') or '')
        port = self.settings.get('port')
        if not port or ',' in server or '\\' in server:
            return None
        return int(port)

    @property
    def connection_string(self):
        driver = self.settings['driver']
        server = self.settings['server']
        if self._port():
            server = f'{server},{self._port()}'
        database = self.settings['database']
        username = self.settings['user']
        password = self.settings['password']
        conn_opts = [
            f'DRIVER={{{driver}}}',
            f'SERVER={server}',
            f'DATABASE={database}',
            f'UID={username}',
            f'PWD={password}',
            'ENCRYPT=yes',
            'TrustServerCertificate=yes',
        ]
        if self.settings.get('authentication'):
            authentication = self.settings.get('authentication')
            conn_opts.append(f'Authentication={authentication}')
        return ';'.join(conn_opts)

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
            exact_types (bool): Return pyarrow-backed columns built from the SQL Server
                column types by the Rust client (column_atlas_native), over TDS without an
                ODBC driver: integers keep their width and stay integers with NULLs, decimal
                and money stay exact, datetimeoffset is in UTC. The query runs on the
                client's own connection, so it reads committed data. Defaults to False,
                which uses pandas read_sql on this client's connection.
            polars (bool): Return a Polars DataFrame with the same types.
            **kwargs: Passed to pandas read_sql. With exact_types or polars, params is
                not supported: write the values into the query.
        """
        if not (exact_types or polars):
            return super().load(
                query_string,
                limit=limit,
                display_query=display_query,
                verbose=verbose,
                **kwargs,
            )
        if kwargs.get('params') is not None:
            raise ValueError(
                'MSSQL.load with exact_types or polars takes no params: write the values '
                'into the query.'
            )
        query = self._enforce_limit(self._clean_query(query_string), limit)

        def __load():
            # The Arrow C stream: Polars takes the columns without a copy.
            frame = pl.DataFrame(self.__native_connection().query(query))
            if polars:
                return frame
            return frame.to_arrow().to_pandas(types_mapper=pd.ArrowDtype)

        if verbose:
            message = f'Loading data with query\n\n{shown_query(display_query or query_string)}\n\n'
            with self.printer.print_msg(message):
                return __load()
        return __load()

    def __native_connection(self):
        """The Rust client's connection (column_atlas_native), kept for the next loads."""
        if getattr(self, '_native', None) is None:
            import column_atlas_native

            server = str(self.settings.get('server') or '')
            settings = dict(
                MSSQL_HOST=server,
                MSSQL_DATABASE=self.settings.get('database') or '',
                MSSQL_USER=self.settings.get('user') or '',
                MSSQL_PASSWORD=self.settings.get('password') or '',
                MSSQL_AUTHENTICATION=self.settings.get('authentication') or '',
                # ODBC connects with ENCRYPT=yes; FreeTDS encrypts when the server offers it.
                MSSQL_ENCRYPT='optional' if self.uses_pymssql else 'yes',
            )
            if self._port():
                settings['MSSQL_PORT'] = str(self._port())
            self._native = column_atlas_native.MsSqlConnection(json.dumps(settings))
        return self._native

    def __export_native(
        self,
        df: DataFrame,
        schema_name: str,
        table_name: str,
        if_exists,
        unique_constraints: List[str] = None,
    ) -> bool:
        """
        Writes the frame through the Rust client (column_atlas_native) by TDS bulk load: the
        schema, the table's DROP and CREATE (the columns get_type chooses) and the rows in one
        transaction, without SQLAlchemy, which cannot connect to Babelfish and sends rows one
        statement each. False when it does not apply (MAGE_MSSQL_NATIVE_EXPORTS=off, no
        native client, a frame Arrow cannot hold): SQLAlchemy writes the frame then. A
        failure of the write itself, which leaves the table as it was, is raised.
        """
        if (os.getenv('MAGE_MSSQL_NATIVE_EXPORTS') or '').strip().lower() in ('off', '0', 'false'):
            return False
        try:
            native = self.__native_connection()
        except Exception:
            return False
        try:
            frame = df.copy()
            for name in frame.columns:
                if frame[name].dtype == object:
                    frame[name] = frame[name].map(
                        lambda value: simplejson.dumps(
                            value, default=encode_complex, ignore_nan=True,
                        ) if isinstance(value, (dict, list, np.ndarray)) else value
                    )
            buffer = io.BytesIO()
            pl.from_pandas(frame).write_ipc_stream(buffer)
        except Exception:
            return False
        schema_name = schema_name or self.default_schema()
        policy = getattr(if_exists, 'value', if_exists) or ExportWritePolicy.REPLACE.value
        full_table_name = f'[{schema_name}].[{table_name}]'
        exists = self.table_exists(schema_name, table_name)
        if exists and policy == ExportWritePolicy.FAIL.value:
            raise ValueError(f'Table \'{schema_name}.{table_name}\' already exists in database.')
        statements = ['SET QUOTED_IDENTIFIER ON', self.build_create_schema_command(schema_name)]
        if exists and policy == ExportWritePolicy.REPLACE.value:
            statements.append(f'DROP TABLE {full_table_name}')
        if not exists:
            # Exports that found no table wait for each other here until the one that creates
            # it commits, then append to it (L-222). An application lock owned by the
            # write's transaction, taken only when the table is missing.
            statements.append(
                'EXEC sp_getapplock @Resource = '
                f'{_unicode_literal(f"mage export {schema_name}.{table_name}")}, '
                "@LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 60000"
            )
        if not exists or policy == ExportWritePolicy.REPLACE.value:
            dtypes = infer_dtypes(df)
            statements.append(self.build_create_table_command(
                {name: self.get_type(df[name], dtypes[name]) for name in dtypes},
                schema_name,
                table_name,
                unique_constraints=unique_constraints,
                if_not_exists=policy != ExportWritePolicy.FAIL.value,
            ))
        native.write(buffer.getvalue(), f'{schema_name}.{table_name}', statements)
        return True

    def default_schema(self) -> str:
        return self.settings.get('schema') or 'dbo'

    def open(self) -> None:
        if self.uses_pymssql:
            try:
                import pymssql
            except ImportError as error:
                raise ImportError(
                    'SQL Server needs pymssql: uv pip install "mage-ml[mssql]"'
                ) from error

            with self.printer.print_msg('Opening connection to MSSQL database'):
                options = dict(
                    server=self.settings['server'],
                    user=self.settings['user'],
                    password=self.settings['password'],
                    database=self.settings['database'],
                )
                if self._port():
                    options['port'] = str(self._port())
                self._ctx = pymssql.connect(**options)
            return

        import pyodbc

        with self.printer.print_msg('Opening connection to MSSQL database'):
            self._ctx = pyodbc.connect(
                self.connection_string,
            )

            # https://github.com/mkleehammer/pyodbc/wiki/Using-an-Output-Converter-function

            def handle_datetimeoffset(dto_value):
                # ref: https://github.com/mkleehammer/pyodbc/issues/134#issuecomment-281739794
                # now struct.unpack: e.g., (2017, 3, 16, 10, 35, 18, 500000000, -6, 0)
                tup = struct.unpack("<6hI2h", dto_value)
                return datetime(
                    tup[0],
                    tup[1],
                    tup[2],
                    tup[3],
                    tup[4],
                    tup[5],
                    tup[6] // 1000,
                    timezone(timedelta(hours=tup[7], minutes=tup[8])),
                )

            self._ctx.add_output_converter(-155, handle_datetimeoffset)

    def build_create_schema_command(self, schema_name: str) -> str:
        return '\n'.join(
            [
                'IF NOT EXISTS (',
                f'SELECT * FROM information_schema.schemata WHERE schema_name = \'{schema_name}\')',
                f'BEGIN EXEC(\'CREATE SCHEMA {schema_name}\') END',
            ]
        )

    def build_create_table_as_command(self, table_name: str, query_string: str) -> str:
        return 'SELECT * INTO {}\nFROM ({}) AS prev'.format(
            table_name,
            query_string,
        )

    def table_exists(self, schema_name: str, table_name: str) -> bool:
        with self.conn.cursor() as cur:
            cur.execute(
                '\n'.join(
                    [
                        'SELECT TOP 1 * FROM information_schema.tables ',
                        f'WHERE table_schema = \'{schema_name}\' AND table_name = \'{table_name}\'',
                    ]
                )
            )
            return len(cur.fetchall()) >= 1

    def upload_dataframe(
        self,
        cursor: Any,
        df: DataFrame,
        db_dtypes: List[str],
        dtypes: List[str],
        full_table_name: str,
        buffer: Union[IO, None] = None,
        **kwargs,
    ) -> None:
        def serialize_obj(val):
            if type(val) is dict or type(val) is np.ndarray:
                return simplejson.dumps(
                    val,
                    default=encode_complex,
                    ignore_nan=True,
                )
            elif type(val) is list and len(val) >= 1 and type(val[0]) is dict:
                return simplejson.dumps(
                    val,
                    default=encode_complex,
                    ignore_nan=True,
                )
            return val

        values_placeholder = ', '.join([self.placeholder for i in range(len(df.columns))])
        # Text columns lose the double quotes that serializing can add.
        values = insert_rows(df, serialize=serialize_obj, strip_quotes=True)

        sql = f'INSERT INTO {full_table_name} VALUES ({values_placeholder})'
        cursor.executemany(sql, values)

    def upload_dataframe_fast(
        self,
        df: DataFrame,
        schema_name: str,
        table_name: str,
        if_exists: ExportWritePolicy = None,
        **kwargs,
    ):
        if not (kwargs.get('unique_conflict_method') and kwargs.get('unique_constraints')) and \
                self.__export_native(df, schema_name, table_name, if_exists,
                                     kwargs.get('unique_constraints')):
            return
        conn_kwargs = extract(kwargs, ['pool_size', 'max_overflow'])
        if self.uses_pymssql:
            connection_url = URL.create(
                'mssql+pymssql',
                username=self.settings['user'],
                password=self.settings['password'],
                host=self.settings['server'],
                port=self._port(),
                database=self.settings['database'],
            )
            engine = create_engine(connection_url, **conn_kwargs)
        else:
            connection_url = URL.create(
                'mssql+pyodbc',
                username=self.settings['user'],
                password=self.settings['password'],
                host=self.settings['server'],
                port=self._port(),
                database=self.settings['database'],
                query=dict(
                    driver=self.settings['driver'],
                    ENCRYPT='yes',
                    TrustServerCertificate='yes',
                ),
            )
            engine = create_engine(
                connection_url,
                fast_executemany=True,
                **conn_kwargs,
            )
        placeholder = self.placeholder

        unique_conflict_method = kwargs.get('unique_conflict_method')
        unique_constraints = kwargs.get('unique_constraints')

        if unique_conflict_method and unique_constraints:

            def merge_table(
                table, conn, keys, data_iter, unique_constraints=unique_constraints
            ):
                dbapi_conn = conn.connection
                with dbapi_conn.cursor() as cur:
                    if table.schema:
                        table_name = f'[{table.schema}].[{table.name}]'
                    else:
                        table_name = table.name

                    values_placeholder = ', '.join([placeholder for i in range(len(keys))])
                    values = [tuple(row) for row in data_iter]
                    sql = MERGE_TABLE_SQL.format(
                        table_name=table_name,
                        values_placeholder=values_placeholder,
                        columns=', '.join([f'[{k}]' for k in keys]),
                        on_clause=' AND '.join(
                            [f's.[{k}] = t.[{k}]' for k in unique_constraints]
                        ),
                        insert=', '.join([f'[{c}]' for c in keys]),
                        values=', '.join([f's.[{c}]' for c in keys]),
                        update=', '.join([f'[{c}] = s.[{c}]' for c in keys]),
                    )
                    cur.executemany(sql, values)

            if UNIQUE_CONFLICT_METHOD_UPDATE == unique_conflict_method:
                df.to_sql(
                    table_name,
                    engine,
                    schema=schema_name,
                    if_exists=if_exists or ExportWritePolicy.APPEND,
                    index=False,
                    method=merge_table,
                )
                return
        sql_kwargs = extract(kwargs, ['chunksize', 'method'])

        df.to_sql(
            table_name,
            engine,
            schema=schema_name,
            if_exists=if_exists or ExportWritePolicy.REPLACE,
            index=False,
            **sql_kwargs,
        )

    def get_type(self, column: Series, dtype: str) -> str:
        """
        The column's type in a table the client creates (export with fast_execute=False):
        text NVARCHAR(MAX), numbers FLOAT, booleans BIT, Decimal objects DECIMAL with the
        values' scale. It made text CHAR(255), which padded values and failed past 255
        characters, numbers DECIMAL(18, 0), which dropped their fractions, and booleans
        CHAR(52).
        """
        if dtype in (PandasTypes.DATETIME, PandasTypes.DATETIME64):
            return 'datetime2'
        elif dtype == PandasTypes.TIME:
            return 'time'
        elif dtype == PandasTypes.DATE:
            return 'date'
        elif dtype == PandasTypes.BYTES:
            return 'varbinary(max)'
        elif dtype == PandasTypes.DECIMAL:
            return self.__decimal_type(column)
        elif dtype in (PandasTypes.FLOATING, PandasTypes.MIXED_INTEGER_FLOAT):
            return 'float'
        elif dtype == PandasTypes.INTEGER:
            # Every width mapped to the same type, and numpy 2 raises OverflowError
            # when narrowing a Python int that does not fit.
            return 'bigint'
        elif dtype == PandasTypes.BOOLEAN:
            return 'bit'
        elif dtype in (
            PandasTypes.TIMEDELTA,
            PandasTypes.TIMEDELTA64,
            PandasTypes.PERIOD,
        ):
            return 'bigint'
        # Text, objects (as JSON), categories, mixed and empty columns.
        return 'nvarchar(max)'

    @staticmethod
    def __decimal_type(column: Series) -> str:
        """DECIMAL(38, s), s the largest scale of the column's Decimal values (at most 18)."""
        scale = 0
        for value in column.dropna():
            exponent = getattr(value, 'as_tuple', lambda: None)()
            if exponent is not None and isinstance(exponent.exponent, int):
                scale = max(scale, -exponent.exponent)
        return f'decimal(38, {min(scale, 18)})'

    def build_create_table_command(
        self,
        dtypes,
        schema_name: str,
        table_name: str,
        unique_constraints: List[str] = None,
        **kwargs,
    ) -> str:
        """
        A unique key's text columns are NVARCHAR(450): an index key holds 900 bytes, so a
        UNIQUE constraint on NVARCHAR(MAX) fails. Only when the table is not there: exports
        that found no table at once each ran CREATE TABLE, and every one but the first
        failed (L-222); SQL Server has no CREATE TABLE IF NOT EXISTS.
        """
        dtypes = {
            name: 'nvarchar(450)' if kind == 'nvarchar(max)' and name in (unique_constraints or [])
            else kind
            for name, kind in dtypes.items()
        }
        create = super().build_create_table_command(
            dtypes, schema_name, table_name, unique_constraints=unique_constraints, **kwargs,
        )
        if not kwargs.get('if_not_exists', True):
            # if_exists='fail': unguarded, so the second of two exports at once fails
            # instead of writing too (I-1110).
            return create
        return f'IF OBJECT_ID({_object_name(schema_name, table_name)}, N\'U\') IS NULL {create}'

    @classmethod
    def with_config(cls, config: BaseConfigLoader) -> 'MSSQL':
        return cls(
            authentication=config[ConfigKey.MSSQL_AUTHENTICATION],
            database=config[ConfigKey.MSSQL_DATABASE],
            schema=config[ConfigKey.MSSQL_SCHEMA],
            driver=config[ConfigKey.MSSQL_DRIVER],
            host=config[ConfigKey.MSSQL_HOST],
            password=config[ConfigKey.MSSQL_PASSWORD],
            port=config[ConfigKey.MSSQL_PORT],
            user=config[ConfigKey.MSSQL_USER],
        )

    def _enforce_limit(self, query: str, limit: int = QUERY_ROW_LIMIT) -> str:
        # MSSQL doesn't support WITH statements in subqueries, so if the user uses a WITH
        # statement in their query, it would break if we tried to enforce a limit.
        return query
