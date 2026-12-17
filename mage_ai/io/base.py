from __future__ import annotations

import functools
import inspect
import io
import json
import os
import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Callable, Dict, Union

from mage_ai.io.constants import SQL_RESERVED_WORDS
from mage_ai.shared.enum import StrEnum
from mage_ai.shared.loaded import lazy_module
from mage_ai.shared.logger import VerbosePrintHandler
from mage_ai.shared.models import BaseEnum
from mage_ai.shared.utils import clean_name

if TYPE_CHECKING:
    from pandas import DataFrame

pd = lazy_module('pandas')
pl = lazy_module('polars')

MASKED_VALUE = "'…'"


def shown_query(query: str) -> str:
    """
    A query as the run log shows it: its string literals masked, so values written in the
    query (emails, names, tokens) stay out of the logs while its shape stays readable.
    Bound parameters never reach the text. Comments and quoted identifiers stay as they are.
    MAGE_LOG_QUERY_VALUES=on shows the values, for local debugging (I-116).
    """
    if not query or os.getenv('MAGE_LOG_QUERY_VALUES', '').lower() in ('on', 'true', '1'):
        return query
    out = []
    i, n = 0, len(query)
    while i < n:
        c = query[i]
        if query.startswith('--', i):
            end = query.find('\n', i)
            end = n if end < 0 else end
            out.append(query[i:end])
            i = end
        elif query.startswith('/*', i):
            end = query.find('*/', i + 2)
            end = n if end < 0 else end + 2
            out.append(query[i:end])
            i = end
        elif c in '"`':
            end = query.find(c, i + 1)
            end = n if end < 0 else end + 1
            out.append(query[i:end])
            i = end
        elif c == '$' and (i == 0 or not (query[i - 1].isalnum() or query[i - 1] == '_')):
            # PostgreSQL's dollar quoting: $$...$$ or $tag$...$tag$.
            tag_end = query.find('$', i + 1)
            tag = query[i:tag_end + 1] if tag_end > 0 else ''
            if tag and all(ch.isalnum() or ch == '_' for ch in tag[1:-1]) and \
                    not tag[1:-1][:1].isdigit():
                end = query.find(tag, tag_end + 1)
                end = n if end < 0 else end + len(tag)
                out.append(MASKED_VALUE)
                i = end
            else:
                out.append(c)
                i += 1
        elif c == "'":
            backslash = i > 0 and query[i - 1] in 'eE' and \
                (i < 2 or not (query[i - 2].isalnum() or query[i - 2] == '_'))
            j = i + 1
            while j < n:
                if backslash and query[j] == '\\':
                    j += 2
                    continue
                if query[j] == "'":
                    if j + 1 < n and query[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            if backslash:
                out.pop()  # the E prefix
            out.append(MASKED_VALUE)
            i = j + 1
        else:
            out.append(c)
            i += 1
    return ''.join(out)

QUERY_ROW_LIMIT = 10_000_000
# What a load does when the query returns more rows than its limit: warn (cut the result at
# the limit and say so), error (raise RowLimitReached) or allow (cut it silently).
ROW_LIMIT_POLICY_ENV = 'MAGE_SQL_ROW_LIMIT_POLICY'
_row_limit = threading.local()


# A compression suffix after a file's format (out.csv.gz), and the name readers use for it.
COMPRESSIONS = {'gz': 'gzip', 'bz2': 'bz2', 'xz': 'xz', 'zst': 'zstd'}


def compression_of(path: Union[os.PathLike, str]) -> Union[str, None]:
    """The compression a file's name says (gzip for out.csv.gz), or None."""
    extension = os.path.splitext(os.path.basename(os.fspath(path)))[1][1:].lower()
    return COMPRESSIONS.get(extension)


def _zstd():
    try:
        from compression import zstd  # Python 3.14

        return zstd
    except ImportError:
        try:
            import zstandard
        except ImportError as error:
            raise ValueError(
                '.zst files need Python 3.14 or the zstandard package.') from error
        return zstandard


def compress(data: bytes, compression: str) -> bytes:
    if compression == 'gzip':
        import gzip

        return gzip.compress(data)
    if compression == 'bz2':
        import bz2

        return bz2.compress(data)
    if compression == 'xz':
        import lzma

        return lzma.compress(data)
    zstd = _zstd()
    return zstd.compress(data) if hasattr(zstd, 'compress') else \
        zstd.ZstdCompressor().compress(data)


def decompress(data: bytes, compression: str) -> bytes:
    if compression == 'gzip':
        import gzip

        return gzip.decompress(data)
    if compression == 'bz2':
        import bz2

        return bz2.decompress(data)
    if compression == 'xz':
        import lzma

        return lzma.decompress(data)
    zstd = _zstd()
    if getattr(zstd, '__name__', '') == 'zstandard':
        # A decompressobj stops at the end of its frame: a file of several frames (files
        # concatenated, writers that flush per chunk) lost every frame after the first,
        # without an error (L-220). Each frame is read in turn, as gzip and lzma do.
        parts = []
        while data:
            reader = zstd.ZstdDecompressor().decompressobj()
            parts.append(reader.decompress(data))
            data = reader.unused_data
        return b''.join(parts)
    return zstd.decompress(data)


# Formats whose pandas reader and writer take compression= and stream a local file.
PANDAS_COMPRESSES = ('csv', 'json', 'xml')


def _local_path(target) -> bool:
    return isinstance(target, (str, os.PathLike)) and '://' not in os.fspath(target)


def read_bytes(input) -> bytes:
    """A file's bytes from a buffer, a local path, or a URL fsspec opens (s3://...)."""
    if hasattr(input, 'read'):
        data = input.read()
        return data.encode() if isinstance(data, str) else data
    path = os.fspath(input)
    if '://' in path:
        import fsspec

        with fsspec.open(path, 'rb') as file:
            return file.read()
    return Path(path).read_bytes()


class RowLimitReached(RuntimeError):
    """A load returned more rows than its limit, with MAGE_SQL_ROW_LIMIT_POLICY=error."""


def row_limit_policy() -> str:
    policy = (os.getenv(ROW_LIMIT_POLICY_ENV) or 'warn').strip().lower()
    return policy if policy in ('warn', 'error', 'allow') else 'warn'


def _cut_at_limit(result, limit: int, source: str):
    if isinstance(result, pd.DataFrame):
        rows, cut = len(result), lambda: result.iloc[:limit]
    elif isinstance(result, pl.DataFrame):
        rows, cut = result.height, lambda: result.head(limit)
    else:
        return result
    if rows <= limit:
        return result
    message = (
        f'{source}.load returned more than its limit of {limit:,} rows, so the result is '
        f'incomplete. Pass a larger limit= to load every row, or set '
        f'{ROW_LIMIT_POLICY_ENV}=error to make a cut result fail the block.'
    )
    policy = row_limit_policy()
    if policy == 'error':
        raise RowLimitReached(message)
    if policy == 'warn':
        print(f'Warning: {message} The first {limit:,} rows are kept.')
    return cut()


def checks_row_limit(load: Callable) -> Callable:
    """
    Makes a load with a row limit say when the limit cut its result: the query asks for
    one row more than the limit, so a complete result of exactly `limit` rows is told apart
    from a cut one. A load that calls another checked load is checked once.
    """
    signature = inspect.signature(load)
    if 'limit' not in signature.parameters:
        return load
    default = signature.parameters['limit'].default

    @functools.wraps(load)
    def wrapper(self, *args, **kwargs):
        if getattr(_row_limit, 'active', False):
            return load(self, *args, **kwargs)
        bound = signature.bind(self, *args, **kwargs)
        limit = bound.arguments.get('limit', default)
        if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
            return load(self, *args, **kwargs)
        bound.arguments['limit'] = limit + 1
        _row_limit.active = True
        try:
            result = load(*bound.args, **bound.kwargs)
        finally:
            _row_limit.active = False
        return _cut_at_limit(result, limit, type(self).__name__)

    return wrapper


class DataSource(StrEnum):
    AIRTABLE = 'airtable'
    ALGOLIA = 'algolia'
    API = 'api'
    BIGQUERY = 'bigquery'
    CHROMA = 'chroma'
    CLICKHOUSE = 'clickhouse'
    DB2 = 'db2'
    DRUID = 'druid'
    DUCKDB = 'duckdb'
    FILE = 'file'
    GOOGLE_CLOUD_STORAGE = 'google_cloud_storage'
    GOOGLE_SHEETS = 'google_sheets'
    KAFKA = 'kafka'
    MYSQL = 'mysql'
    MSSQL = 'sqlserver'
    OPENSEARCH = 'opensearch'
    PINOT = 'pinot'
    POSTGRES = 'postgres'
    QDRANT = 'qdrant'
    REDSHIFT = 'redshift'
    S3 = 's3'
    SNOWFLAKE = 'snowflake'
    SPARK = 'spark'
    TRINO = 'trino'
    WEAVIATE = 'weaviate'


# PyTables unpickles values stored in an HDF5 file, so a crafted file runs code when it is
# read, and no fixed release exists (GHSA-3r7g-mq96-7hhc; tables 3.11.1 the latest,
# checked 2026-12-07). Remove the warning once a fixed tables ships (the daily audit shows
# it). G4, I-624.
HDF5_WARNING = (
    'Warning: reading an HDF5 file runs code stored in it if the file was crafted to '
    '(PyTables, GHSA-3r7g-mq96-7hhc, no fixed release). Read HDF5 only from sources you '
    'trust; Parquet keeps the same data without that risk.'
)


def _read_hdf_with_warning(*args, **kwargs):
    print(HDF5_WARNING)
    return pd.read_hdf(*args, **kwargs)


class FileFormat(StrEnum):
    CSV = 'csv'
    JSON = 'json'
    PARQUET = 'parquet'
    HDF5 = 'hdf5'
    XML = 'xml'
    EXCEL = 'excel'

    @classmethod
    def from_extension(cls, ext: str):
        if ext == 'csv':
            return cls.CSV
        elif ext == 'json':
            return cls.JSON
        elif ext == 'parquet':
            return cls.PARQUET
        elif ext == 'hdf5':
            return cls.HDF5
        elif ext == 'xml':
            return cls.XML
        elif ext in ('xls', 'xlsx'):
            return cls.EXCEL
        else:
            raise ValueError(
                f'None file format found for this file extension: {ext}'
            )


class ExportWritePolicy(BaseEnum):
    APPEND = 'append'
    FAIL = 'fail'
    REPLACE = 'replace'


class BaseIO(ABC):
    """
    Data connector interface. All data connectors must inherit from this interface.
    """

    def __init__(self, verbose=False) -> None:
        self.verbose = verbose
        self.printer = VerbosePrintHandler(f'{type(self).__name__} initialized', verbose=verbose)

    def _enforce_limit(self, query: str, limit: int = QUERY_ROW_LIMIT) -> str:
        """
        Modifies SQL SELECT query to enforce a limit on the number of rows returned by the query.
        This method is currently supports PostgreSQL syntax, which means it can be used with
        PostgreSQL, Amazon Redshift, Snowflake, and Google BigQuery.

        Args:
            query (str): The SQL query to modify
            limit (int): The limit on the number of rows to return.

        Returns:
            str: Modified query with limit on row count returned.
        """
        query = query.strip(';')

        return f"""
WITH subquery AS (
    {query}
)

SELECT *
FROM subquery
LIMIT {limit}
"""

    @abstractmethod
    def load(self, *args, **kwargs) -> DataFrame:
        """
        Loads a data frame from source, returns it to memory. Subclasses must
        override this method to specify how this data frame is to be returned.

        Returns:
            DataFrame: dataframe returned by the source.
        """
        pass

    @abstractmethod
    def export(self, df: DataFrame, *args, **kwargs) -> None:
        """
        Exports the input dataframe to the specified source. Subclasses must override
        this method to specify of this data frame should be exported.

        Args:
            df (DataFrame): Data frame to export.
        """
        pass


class BaseFile(BaseIO):
    """
    Data connector for file-like data sources (for example, loading from local
    filesystem or external file storages such as AWS S3)
    """

    @abstractmethod
    def exists(self, *args, **kwargs) -> bool:
        """
        Checks if content exists at the specified path.
        """
        pass

    def _get_file_format(self, filepath: Union[os.PathLike, str]) -> str:
        name = os.path.basename(os.fspath(filepath))
        if compression_of(name):
            # out.csv.gz is a CSV file (I-1079): the format is the extension before it.
            name = os.path.splitext(name)[0]
        return FileFormat.from_extension(os.path.splitext(name)[-1][1:])

    def __get_reader(self, format: Union[FileFormat, str, None]) -> Callable:
        """
        Gets data frame reader based on file format

        Args:
            format (Union[FileFormat, str]): Format to get reader for.

        Raises:
            ValueError: Raised if invalid format specified.

        Returns:
            Callable: Returns the reader function that reads a dataframe from file
        """
        if format == FileFormat.CSV:
            return pd.read_csv
        elif format == FileFormat.JSON:
            return pd.read_json
        elif format == FileFormat.PARQUET:
            return pd.read_parquet
        elif format == FileFormat.HDF5:
            return _read_hdf_with_warning
        elif format == FileFormat.XML:
            return pd.read_xml
        elif format == FileFormat.EXCEL:
            return pd.read_excel
        else:
            raise ValueError(f"Invalid format '{format}' specified.")

    def _read(
        self,
        input: Union[IO, os.PathLike, str],
        format: Union[FileFormat, str, None],
        limit: int = QUERY_ROW_LIMIT,
        exact_types: bool = False,
        polars: bool = False,
        compressed: Union[str, None] = None,
        **kwargs,
    ) -> Union[DataFrame, pl.DataFrame]:
        """
        Loads the data frame from the filepath or buffer specified.

        Args:
            input (Union[IO, os.PathLike]): Input buffer to read dataframe from.
            Can be a stream or a filepath.
            format (Union[FileFormat, str]): Format of the data frame as stored
            in stream or filepath.
            exact_types (bool): Return pyarrow-backed pandas columns. Integers with
            missing values stay integers, and decimals, nested values and string
            columns keep their types. Applies to CSV, JSON and Parquet.
            polars (bool): Return a Polars data frame, read by Polars. Applies to CSV,
            JSON and Parquet.
            compressed (str): The file's compression (compression_of its name): gzip, bz2,
            xz or zstd. Read buffers and Polars too, which do not infer it from a name.

        Returns:
            DataFrame: Data frame object loaded from the specified data frame.
        """
        if compressed and 'compression' not in kwargs:
            if _local_path(input) and not (exact_types or polars) \
                    and str(format) in PANDAS_COMPRESSES:
                # pandas streams a local file it decompresses itself; read whole first, a
                # large .csv.gz needed its decompressed size again in memory.
                kwargs['compression'] = compressed
            else:
                input = io.BytesIO(decompress(read_bytes(input), compressed))
        if (exact_types or polars) and format in (
            FileFormat.CSV, FileFormat.JSON, FileFormat.PARQUET,
        ):
            if exact_types and format == FileFormat.PARQUET:
                from mage_ai.data_preparation.storage.base_storage import (
                    read_parquet_table,
                )

                # pyarrow restores the index pandas stored in the file; Polars does not.
                return read_parquet_table(input, **kwargs).to_pandas(
                    types_mapper=pd.ArrowDtype,
                )
            df = self.__read_polars(input, format, **kwargs)
            if polars:
                return df
            return df.to_pandas(use_pyarrow_extension_array=True)

        if format == FileFormat.PARQUET:
            from mage_ai.data_preparation.storage.base_storage import (
                read_pandas_parquet,
            )

            # pd.read_parquet fails on list and struct columns pandas wrote from
            # pd.ArrowDtype columns.
            return read_pandas_parquet(input, **kwargs)
        reader = self.__get_reader(format)
        df = reader(input, **kwargs)
        return df

    def __read_polars(
        self,
        input: Union[IO, os.PathLike, str],
        format: Union[FileFormat, str],
        **kwargs,
    ) -> pl.DataFrame:
        if format == FileFormat.PARQUET:
            return pl.read_parquet(input, **kwargs)
        # Polars infers types from the first 100 rows by default, and fails on a later
        # row that does not fit them.
        kwargs.setdefault('infer_schema_length', None)
        if format == FileFormat.CSV:
            return pl.read_csv(input, **kwargs)

        content = input.read() if hasattr(input, 'read') else Path(input).read_bytes()
        if isinstance(content, str):
            content = content.encode()
        start = content.lstrip()[:1]
        if start == b'[':
            # A JSON array of rows, as Polars writes it.
            return pl.read_json(io.BytesIO(content), **kwargs)
        if start == b'{' and content.strip().count(b'\n') == 0:
            document = json.loads(content)
            if document and all(isinstance(v, dict) for v in document.values()):
                # pandas writes {column: {index: value}} by default, which Polars reads
                # as one row of structs. pd.read_json would turn integers with nulls
                # into floats.
                return pl.DataFrame(
                    {column: list(values.values()) for column, values in document.items()},
                    strict=False,
                )
        return pl.read_ndjson(io.BytesIO(content), **kwargs)

    def __trim_df(self, df: DataFrame, limit: int = QUERY_ROW_LIMIT) -> DataFrame:
        """
        Truncates data frame to `limit` rows

        Args:
            df (DataFrame): Data frame to truncate out.

        Returns:
            DataFrame: Truncated data frame with removed rows.
        """
        return df[:limit]

    def _write(
        self,
        df,
        format: Union[FileFormat, str, None],
        output: Union[IO, os.PathLike, str],
        compressed: Union[str, None] = None,
        **kwargs,
    ) -> None:
        """
        Base method for writing a data frame to some buffer or file.

        Two caveats if the format is HDF5:
        - Data frames can only be written to files, not to buffers
        - The default key under which the data frame is stored is the
          stem of the filename. For example, if the file to write the HDF5 file
          to is 'storage/my_dataframe.hdf5', the key would be 'my_dataframe'. This
          can be overridden using the `key` keyword argument.

        Args:
            df (DataFrame): Data frame to write.
            format (Union[FileFormat, str]): Format to write the data frame as.
            output (Union[IO, os.PathLike]): Output stream/filepath to write data frame to.
        """
        if format is None:
            format = FileFormat.PARQUET
        if compressed and 'compression' not in kwargs and _local_path(output) \
                and isinstance(df, pd.DataFrame) and str(format) in PANDAS_COMPRESSES:
            # pandas compresses as it writes a local file.
            kwargs['compression'] = compressed
            compressed = None
        if compressed and 'compression' not in kwargs:
            if format == FileFormat.HDF5:
                raise ValueError('HDF5 files are not written compressed by name: use a .hdf5 '
                                 'name, or pass complevel= for HDF5\'s own compression.')
            # Written whole, then compressed (I-1079): buffers and Polars frames ignored a
            # .gz name.
            plain = io.BytesIO()
            self._write(df, format, plain, **kwargs)
            data = compress(plain.getvalue(), compressed)
            if hasattr(output, 'write'):
                output.write(data)
            else:
                with open(output, 'wb') as file:
                    file.write(data)
            return
        writer = self.__get_writer(df, format)
        if format == FileFormat.HDF5:
            if isinstance(output, io.IOBase):
                raise ValueError('Cannot write HDF5 file to buffer of any type.')
            name = os.path.splitext(os.path.basename(output))[0]
            kwargs.setdefault('key', name)
        elif format == FileFormat.PARQUET and isinstance(df, pd.DataFrame):
            if 'coerce_timestamps' not in kwargs and any(
                'datetime64[ns' in str(dtype) or 'timestamp[ns' in str(dtype)
                for dtype in df.dtypes
            ):
                # Nanosecond columns are written in microseconds, which Spark, Athena and
                # Hive read as TIMESTAMP_MICROS. A value with nanoseconds raises; pass
                # coerce_timestamps=None to write nanoseconds. Frames without nanosecond
                # columns keep their units. The writer used to coerce every frame to
                # milliseconds, which dropped the microseconds without an error.
                kwargs['coerce_timestamps'] = 'us'
                kwargs.setdefault('allow_truncated_timestamps', False)
        elif format in (FileFormat.CSV, FileFormat.EXCEL) and isinstance(df, pd.DataFrame):
            if df.index.name is None and df.index.equals(pd.RangeIndex(len(df))):
                # The default index holds only row numbers; written to the file, it is read
                # back as an extra column named 'Unnamed: 0'.
                kwargs.setdefault('index', False)
        elif format == FileFormat.JSON and isinstance(df, pd.DataFrame):
            # pandas deprecates epoch milliseconds as the default date format.
            kwargs.setdefault('date_format', 'iso')
            kwargs.setdefault('date_unit', 'us')
        writer(output, **kwargs)

    def __get_writer(
        self,
        df,
        format: Union[FileFormat, str, None],
    ) -> Callable:
        """
        Fetches the appropriate file writer based on format

        Args:
            df (DataFrame): Data frame to get file writer for.
            format (Union[FileFormat, str]): Format to write the data frame as.

        Returns:
            Callable: File writer method
        """
        if isinstance(df, pl.DataFrame):  # polars DataFrame
            if format == FileFormat.CSV:
                return df.write_csv
            elif format == FileFormat.JSON:
                return df.write_json
            elif format == FileFormat.HDF5:
                # Polars writes neither HDF5 nor XML.
                return df.to_pandas().to_hdf
            elif format == FileFormat.XML:
                return df.to_pandas().to_xml
            elif format == FileFormat.EXCEL:
                return df.write_excel
            return df.write_parquet

        elif isinstance(df, pd.DataFrame):  # pandas DataFrame
            if format == FileFormat.CSV:
                return df.to_csv
            elif format == FileFormat.JSON:
                return df.to_json
            elif format == FileFormat.HDF5:
                return df.to_hdf
            elif format == FileFormat.XML:
                return df.to_xml
            elif format == FileFormat.EXCEL:
                return df.to_excel
            return df.to_parquet

    def __del__(self):
        if self.verbose and self.printer.exists_previous_message:
            print('')


class BaseSQLDatabase(BaseIO):
    """
    Base data connector for connecting to a SQL database. This adds `query` method which allows
    a user to send queries to the database server.
    """

    @abstractmethod
    def execute(self, query_string: str, **kwargs) -> None:
        """
        Sends query to the connected database

        Args:
            query_string (str): Query to send to the connected database.
            **kwargs: Additional arguments to pass to query, such as query configurations
        """
        pass

    def sample(self, schema: str, table: str, size: int = QUERY_ROW_LIMIT, **kwargs) -> DataFrame:
        """
        Sample data from a table in the connected database. Sample is not
        guaranteed to be random.

        Args:
            schema (str): The schema to select the table from.
            size (int): The number of rows to sample. Defaults to 10,000,000.
            table (str): The table to sample from in the connected database.

        Returns:
            DataFrame: Sampled data from the data frame.
        """
        return self.load(f'SELECT * FROM {schema}.{table} LIMIT {str(size)};', **kwargs)

    def _clean_query(self, query_string: str) -> str:
        """
        Cleans query before sending to database. Cleaning steps include:
        - Removing surrounding whitespace, newlines, and tabs

        Args:
            query_string (str): Query string to clean

        Returns:
            str: Clean query string
        """
        return query_string.strip(' \n\t')

    def _clean_column_name(
        self,
        column_name: str,
        allow_reserved_words: bool = False,
        auto_clean_name: bool = True,
        case_sensitive: bool = False,
    ) -> str:
        if not auto_clean_name:
            return column_name
        col_new = clean_name(column_name, case_sensitive=case_sensitive)
        if not allow_reserved_words and col_new.upper() in SQL_RESERVED_WORDS:
            col_new = f'_{col_new}'
        return col_new

    def execute_query_raw(self, query: str, configuration: Dict = None, **kwargs) -> None:
        pass


class BaseSQLConnection(BaseSQLDatabase):
    """
    Data connector for connected SQL data sources. Can be used as a context manager or by
    manually opening or closing the connection to the SQL data source after data loading
    is complete.

    WARNING: queries may continue to run on data source unless connection manually closed.
    For this reason it is recommended to use a context
    manager when connecting to external data sources.
    """

    def __init__(self, verbose: bool = False, **kwargs) -> None:
        """
        Initializes the connection with the settings given as keyword arguments.
        Specific data connectors will have access to different settings.
        """
        super().__init__(verbose=verbose)
        self.settings = kwargs

    def close(self) -> None:
        """
        Close the underlying connection to the SQL data source if open. Else will do nothing.
        """
        if '_ctx' in self.__dict__:
            self._ctx.close()
            del self._ctx
        if self.verbose and self.printer.exists_previous_message:
            print('')

    def commit(self) -> None:
        """
        Commits all changes made to database since last commit
        """
        self.conn.commit()

    @property
    def conn(self) -> Any:
        """
        Returns the connection object to the SQL data source. The exact connection type depends
        on the source and the definition of the data connector.
        """
        try:
            return self._ctx
        except AttributeError:
            raise ConnectionError(
                'No connection currently open. Open a new connection to access this property.'
            )

    @abstractmethod
    def open(self) -> None:
        """
        Opens an underlying connection to the SQL data source.
        """
        pass

    def rollback(self) -> None:
        """
        Rolls back (deletes) all changes made to database since last commit.
        """
        self.conn.rollback()

    def __del__(self):
        self.close()

    def __enter__(self):
        self.open()
        return self

    def __exit__(self, *args):
        self.close()
