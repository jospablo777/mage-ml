import warnings
from contextlib import contextmanager
from io import StringIO
from typing import IO, Any, Dict, List, Mapping, Optional, Union

import polars as pl
from pandas import DataFrame, Series, read_sql

from mage_ai.io.base import (
    QUERY_ROW_LIMIT,
    BaseSQLConnection,
    ExportWritePolicy,
    checks_row_limit,
    shown_query,
)
from mage_ai.io.config import BaseConfigLoader
from mage_ai.io.export_utils import (
    PandasTypes,
    clean_df_for_export,
    gen_table_creation_query,
    infer_dtypes,
    to_pandas_frame,
)
from mage_ai.shared.pandas_utils import timedelta_to_nanoseconds


def strip_bound_comments(query: str) -> str:
    """
    The query without its SQL comments, for loads with params: drivers that bind
    %(name)s or %s placeholders (psycopg2, PyMySQL) read them inside comments too, so a
    comment such as `-- uses %(path)s` failed with a KeyError.
    """
    from mage_ai.data_preparation.models.block.sql.utils.statements import (
        strip_comments,
    )

    return strip_comments(query)


@contextmanager
def ignore_dbapi_connection_warning():
    """
    Silence pandas' warning that read_sql supports only SQLAlchemy and sqlite3
    connections, for one call. The clients used to call warnings.filterwarnings, which
    silenced every UserWarning for the rest of the process.
    """
    with warnings.catch_warnings():
        warnings.filterwarnings(
            'ignore',
            message='pandas only supports SQLAlchemy connectable',
            category=UserWarning,
        )
        yield

class BaseSQL(BaseSQLConnection):
    # Whether a with block that ends without an error commits what execute() ran. On for
    # drivers that open a transaction for a statement and roll it back on close, which
    # discarded execute() without a word (I-1080). Postgres checks its transaction status.
    commit_on_exit = False

    def __exit__(self, exc_type, *args):
        connection = self.__dict__.get('_ctx')
        try:
            if exc_type is None and self.commit_on_exit and connection is not None:
                connection.commit()
        finally:
            self.close()

    @classmethod
    def with_config(cls, config: BaseConfigLoader):
        """
        Initializes SQL loader from configuration loader

        Args:
            config (BaseConfigLoader): Configuration loader object
        """
        raise Exception('Subclasses must override this method.')

    def get_type(self, column: Series, dtype: str) -> str:
        """
        Maps pandas Data Frame column to SQL type

        Args:
            series (Series): Column to map
            dtype (str): Pandas data type of this column

        Raises:
            ConversionError: Returned if this type cannot be converted to a SQL data type

        Returns:
            str: SQL data type for this column
        """
        raise Exception('Subclasses must override this method.')

    def build_create_schema_command(
        self,
        schema_name: str
    ) -> str:
        return f'CREATE SCHEMA IF NOT EXISTS {schema_name};'

    def _create_table(self, cursor, query: str) -> None:
        """Runs the CREATE TABLE statement of an export."""
        cursor.execute(query)

    def build_create_table_command(
        self,
        dtypes: Mapping[str, str],
        schema_name: str,
        table_name: str,
        auto_clean_name: bool = True,
        case_sensitive: bool = False,
        unique_constraints: List[str] = None,
        overwrite_types: Dict = None,
        skip_semicolon_at_end: bool = False,
        **kwargs,
    ) -> str:
        if unique_constraints is None:
            unique_constraints = []
        return gen_table_creation_query(
            dtypes,
            schema_name,
            table_name,
            auto_clean_name=auto_clean_name,
            case_sensitive=case_sensitive,
            unique_constraints=unique_constraints,
            overwrite_types=overwrite_types,
            skip_semicolon_at_end=skip_semicolon_at_end,
        )

    def build_create_table_as_command(
        self,
        table_name: str,
        query_string: str,
    ) -> str:
        return 'CREATE TABLE {} AS\n{}'.format(
            table_name,
            query_string,
        )

    def default_database(self) -> str:
        return None

    def _before_drop_table(self, cursor, full_table_name: str) -> None:
        """Runs before export drops a table it replaces, in the same transaction."""

    def default_schema(self) -> str:
        return None

    def open(self) -> None:
        """
        Opens a connection to the SQL database specified by the parameters.
        """
        raise Exception('Subclasses must override this method.')

    def table_exists(self, schema_name: str, table_name: str) -> bool:
        """
        Returns whether the specified table exists.

        Args:
            schema_name (str): Name of the schema the table belongs to.
            table_name (str): Name of the table to check existence of.

        Returns:
            bool: True if the table exists, else False.
        """
        raise Exception('Subclasses must override this method.')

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
        raise Exception('Subclasses must override this method.')

    def execute(self, query_string: str, **query_vars) -> None:
        """
        Sends query to the connected database.

        Args:
            query_string (str): SQL query string to apply on the connected database.
            query_vars: Variable values to fill in when using format strings in query.
        """
        with self.printer.print_msg(f'Executing query \'{shown_query(query_string)}\''):
            query_string = self._clean_query(query_string)
            with self.conn.cursor() as cur:
                cur.execute(query_string, **query_vars)

    def execute_query_raw(self, query: str, **kwargs) -> None:
        with self.conn.cursor() as cursor:
            result = cursor.execute(query)
        self.conn.commit()
        return result

    def execute_queries(
        self,
        queries: List[str],
        query_variables: List[Dict] = None,
        commit: bool = False,
        fetch_query_at_indexes: List[bool] = None,
    ) -> List:
        results = []

        with self.conn.cursor() as cursor:
            for idx, query in enumerate(queries):
                variables = query_variables[idx] \
                                if query_variables and idx < len(query_variables) \
                                else {}
                query = self._clean_query(query)

                if fetch_query_at_indexes and idx < len(fetch_query_at_indexes) and \
                        fetch_query_at_indexes[idx]:
                    result = self.fetch_query(
                        cursor,
                        query,
                    )
                else:
                    result = cursor.execute(query, **variables)

                results.append(result)

        if commit:
            self.conn.commit()

        return results

    def fetch_query(self, cursor, query: str) -> Any:
        return read_sql(query, self.conn)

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
        Loads data from the connected database into a Pandas data frame based on the query given.
        This will fail if the query returns no data from the database. This function will load at
        maximum 10,000,000 rows of data. To operate on more data, consider performing data
        transformations in warehouse.

        Args:
            query_string (str): Query to execute on the database.
            limit (int, Optional): The number of rows to limit the loaded dataframe to. Defaults
                to 10,000,000.
            **kwargs: Additional query parameters.

        Returns:
            DataFrame: The data frame corresponding to the data returned by the given query.
        """
        print_message = 'Loading data'
        if verbose:
            print_message += ' with query'

            if display_query:
                for line in shown_query(display_query).split('\n'):
                    print_message += f'\n{line}'
            else:
                print_message += f'\n\n{shown_query(query_string)}\n\n'

        query_string = self._clean_query(query_string)
        if kwargs.get('params') is not None:
            query_string = strip_bound_comments(query_string)

        with self.printer.print_msg(print_message), ignore_dbapi_connection_warning():
            return read_sql(
                self._enforce_limit(query_string, limit),
                self.conn,
                **kwargs,
            )

    def _append_query(self, cursor, full_table_name: str, query_string: str) -> str:
        """The statement that appends a query's rows to an existing table."""
        return 'INSERT INTO {}\n{}'.format(full_table_name, query_string)

    def _full_table_name(self, schema_name: Optional[str], table_name: str) -> str:
        """The table name as written in statements. Clients that quote names override it."""
        if schema_name:
            return f'{schema_name}.{table_name}'
        return table_name

    def export(
        self,
        df: DataFrame,
        # Optional configs but commonly used
        schema_name: str = None,
        table_name: str = None,
        if_exists: ExportWritePolicy = ExportWritePolicy.REPLACE,
        index: bool = False,
        verbose: bool = True,
        # Other optional configs
        allow_reserved_words: bool = False,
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
        Exports dataframe to the connected database from a Pandas data frame. If table doesn't
        exist, the table is automatically created. If the schema doesn't exist, the schema is
        also created.

        Args:
            schema_name (str): Name of the schema of the table to export data to.
            table_name (str): Name of the table to insert rows from this data frame into.
            if_exists (ExportWritePolicy): Specifies export policy if table exists. Either
                - `'fail'`: throw an error.
                - `'replace'`: drops existing table and creates new table of same name.
                - `'append'`: appends data frame to existing table. In this case the schema must
                                match the original table.
            Defaults to `'replace'`.
            index (bool): If true, the data frame index is also exported alongside the table.
                            Defaults to False.
            **kwargs: Additional query parameters.
        """
        if table_name is None:
            raise Exception('Please provide a table_name argument in the export method.')

        if schema_name is None:
            schema_name = self.default_schema()

        if type(df) is dict:
            df = DataFrame([df])
        elif type(df) is list:
            df = DataFrame(df)
        elif isinstance(df, (pl.DataFrame, pl.LazyFrame)):
            # The SQL exporters build their statements from pandas dtypes.
            df = to_pandas_frame(df)

        full_table_name = self._full_table_name(schema_name, table_name)

        if not query_string:
            if index:
                df = df.reset_index()

            # Clean dataframe
            dtypes = infer_dtypes(df)
            df = clean_df_for_export(df, self.clean, dtypes)

            # Clean column names
            if auto_clean_name:
                col_mapping = {col: self._clean_column_name(
                                            col,
                                            allow_reserved_words=allow_reserved_words,
                                            case_sensitive=case_sensitive)
                               for col in df.columns}
                collisions = {}
                for col, cleaned in col_mapping.items():
                    collisions.setdefault(cleaned, []).append(col)
                collisions = {k: v for k, v in collisions.items() if len(v) > 1}
                if collisions:
                    raise ValueError(
                        'Columns would have the same name after cleaning, and one would '
                        f'overwrite the other: {collisions}. Rename them before exporting.',
                    )
                df = df.rename(columns=col_mapping)
            dtypes = infer_dtypes(df)

        def __process():
            if not query_string and kwargs.get('fast_execute', True) and \
                    hasattr(self, 'upload_dataframe_fast') and callable(self.upload_dataframe_fast):
                self.upload_dataframe_fast(
                    df,
                    schema_name,
                    table_name,
                    if_exists=if_exists,
                    unique_conflict_method=unique_conflict_method,
                    unique_constraints=unique_constraints,
                    **kwargs,
                )
                return

            buffer = StringIO()
            table_exists = self.table_exists(schema_name, table_name)

            with self.conn.cursor() as cur:
                if schema_name:
                    query = self.build_create_schema_command(schema_name)
                    cur.execute(query)

                should_create_table = not table_exists

                if table_exists:
                    if ExportWritePolicy.FAIL == if_exists:
                        raise ValueError(
                            f'Table \'{full_table_name}\' already exists in database.'
                        )
                    elif ExportWritePolicy.REPLACE == if_exists:
                        if drop_table_on_replace:
                            self._before_drop_table(cur, full_table_name)
                            cmd = f'DROP TABLE {full_table_name}'
                            if cascade_on_drop:
                                cmd = f'{cmd} CASCADE'
                            cur.execute(cmd)
                            should_create_table = True
                        else:
                            cur.execute(f'DELETE FROM {full_table_name}')

                if query_string:
                    query = self.build_create_table_as_command(
                        full_table_name,
                        query_string,
                    )

                    if ExportWritePolicy.APPEND == if_exists and table_exists:
                        query = self._append_query(cur, full_table_name, query_string)
                    cur.execute(query)
                else:
                    db_dtypes = {col: self.get_type(df[col], dtypes[col]) for col in dtypes}
                    if should_create_table:

                        query = self.build_create_table_command(
                            db_dtypes,
                            schema_name,
                            table_name,
                            auto_clean_name=auto_clean_name,
                            case_sensitive=case_sensitive,
                            unique_constraints=unique_constraints,
                            overwrite_types=overwrite_types,
                            skip_semicolon_at_end=skip_semicolon_at_end,
                            if_not_exists=ExportWritePolicy.FAIL != if_exists,
                        )
                        self._create_table(cur, query)
                    self.upload_dataframe(
                        cur,
                        df,
                        db_dtypes,
                        dtypes,
                        full_table_name,
                        allow_reserved_words=allow_reserved_words,
                        buffer=buffer,
                        case_sensitive=case_sensitive,
                        auto_clean_name=auto_clean_name,
                        unique_conflict_method=unique_conflict_method,
                        unique_constraints=unique_constraints,
                        **kwargs,
                    )
            self.conn.commit()

        if verbose:
            with self.printer.print_msg(
                f'Exporting data to \'{full_table_name}\''
            ):
                __process()
        else:
            __process()

    def clean(self, column: Series, dtype: str) -> Series:
        """
        Cleans column in order to write data frame to PostgreSQL database

        Args:
            column (Series): Column to clean
            dtype (str): The pandas data types of this column

        Returns:
            Series: Cleaned column
        """
        if dtype == PandasTypes.CATEGORICAL:
            return column.astype(str)
        elif dtype in (PandasTypes.TIMEDELTA, PandasTypes.TIMEDELTA64):
            # Series.view was removed in pandas 3, and timedelta columns no longer
            # default to nanosecond resolution.
            return timedelta_to_nanoseconds(column)
        elif dtype == PandasTypes.PERIOD:
            return column.astype('int64')
        else:
            return column
