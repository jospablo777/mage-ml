"""
ClickHouse results as pandas frames through Arrow (CH-P1).

clickhouse-connect builds a frame from ClickHouse's native format value by value
(query_df); its Arrow format arrives in columns. A million rows of integers, floats, text and
times loaded in 3.1 s through query_df and in 0.26 s through Arrow, on ClickHouse 25.8.

The frame must be the one query_df makes, column type for column type, or code downstream
changes behavior. Arrow carries some ClickHouse types in other forms (Date as days in a
UInt16, DateTime as seconds in a UInt32, Nullable integers as plain arrays), so each column
is converted from its ClickHouse type. A query with any column outside the types below runs
through query_df as before. One difference, on purpose: a Nullable DateTime64 with a zone is
always datetime64 (NaT for nulls); query_df made it an object column when a value was null.
"""
import re
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

INTEGERS = {'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64'}
DATETIME64 = re.compile(r"^DateTime64\((\d)(?:,\s*'([^']+)')?\)$")
UNITS = {0: 's', 3: 'ms', 6: 'us', 9: 'ns'}
DECIMAL = re.compile(r'^Decimal\(\d+,\s*\d+\)$')

Converter = Callable[[pa.ChunkedArray], pd.Series]


def _unwrap(clickhouse_type: str) -> Tuple[str, bool]:
    """(the inner type, whether it is Nullable), LowCardinality taken off."""
    text = clickhouse_type.strip()
    nullable = False
    for wrapper in ('LowCardinality(', 'Nullable('):
        if text.startswith(wrapper) and text.endswith(')'):
            text = text[len(wrapper):-1].strip()
            nullable = nullable or wrapper == 'Nullable('
            if text.startswith('Nullable(') and text.endswith(')'):
                text, nullable = text[len('Nullable('):-1].strip(), True
    return text, nullable


def _integers(nullable: bool, name: str) -> Converter:
    # Nullable(Int64) is pandas' Int64, Int64 numpy's int64, as query_df makes them.
    dtype = name if nullable else name.lower()

    def convert(values: pa.ChunkedArray) -> pd.Series:
        if nullable:
            return pd.Series(values.to_pandas(types_mapper=pd.ArrowDtype)).astype(dtype)
        return values.to_pandas().astype(dtype)
    return convert


def _datetimes(unit: str, zone: Optional[str]) -> Converter:
    def convert(values: pa.ChunkedArray) -> pd.Series:
        series = values.to_pandas()
        if not isinstance(series.dtype, pd.DatetimeTZDtype):
            series = pd.to_datetime(series, utc=True)
        series = series.dt.tz_convert(zone) if zone else series.dt.tz_convert(None)
        return series.astype(f'datetime64[{unit}, {zone}]' if zone else f'datetime64[{unit}]')
    return convert


def _from_count(unit: str, seconds_each: int) -> Converter:
    """Date (days) and DateTime (seconds), which Arrow carries as counts."""
    def convert(values: pa.ChunkedArray) -> pd.Series:
        counts = pc.cast(values, pa.int64()).to_pandas()
        if seconds_each != 1:
            counts = counts * seconds_each
        return pd.to_datetime(counts, unit='s').astype(f'datetime64[{unit}]')
    return convert


def converter(clickhouse_type: str) -> Optional[Converter]:
    """How a column of this type becomes what query_df makes, or None to use query_df."""
    inner, nullable = _unwrap(clickhouse_type)
    if inner in INTEGERS:
        return _integers(nullable, inner)
    if inner == 'Float64':
        return lambda values: values.to_pandas().astype('float64')
    if inner == 'Float32':
        # Nullable(Float32) is float64 with NaN in query_df's frames.
        target = pa.float64() if nullable else pa.float32()
        return lambda values: pc.cast(values, target).to_pandas()
    if inner == 'String':
        return lambda values: values.to_pandas().astype('string')
    if inner == 'Bool' and not nullable:
        return lambda values: values.to_pandas().astype('bool')
    if DECIMAL.match(inner):
        return lambda values: values.to_pandas().astype(object)
    if inner == 'Date32':
        return lambda values: pd.to_datetime(values.to_pandas()).astype('datetime64[s]')
    if inner == 'Date':
        return _from_count('s', 86400)
    if inner == 'DateTime' or (inner.startswith('DateTime(') and inner.endswith(')')):
        return _from_count('s', 1)
    found = DATETIME64.match(inner)
    if found and UNITS.get(int(found.group(1))):
        # A Nullable column with a zone is datetime64 with NaT for its nulls. query_df made
        # it datetime64 when no value was null and an object column when one was: a column
        # type that changed with the data.
        return _datetimes(UNITS[int(found.group(1))], found.group(2))
    return None


def converters(described: List[Tuple[str, str]]) -> Optional[Dict[str, Converter]]:
    """A converter per column, or None when a column needs query_df (or names repeat)."""
    found = {}
    for name, clickhouse_type in described:
        convert = converter(clickhouse_type)
        if convert is None or name in found:
            return None
        found[name] = convert
    return found


def frame(table: pa.Table, convert: Dict[str, Converter]) -> pd.DataFrame:
    return pd.DataFrame({name: convert[name](table.column(name)) for name in table.column_names})


def _plain(series: pd.Series, clickhouse_type: Optional[str]) -> bool:
    """A column Arrow carries into its ClickHouse column as insert_df would write it."""
    if clickhouse_type is None:
        return False
    inner, _ = _unwrap(clickhouse_type)
    dtype = series.dtype
    if inner in INTEGERS:
        return pd.api.types.is_integer_dtype(dtype) and not pd.api.types.is_bool_dtype(dtype)
    if inner in ('Float32', 'Float64'):
        return pd.api.types.is_float_dtype(dtype)
    if inner == 'Bool':
        return pd.api.types.is_bool_dtype(dtype)
    if inner == 'String':
        return pd.api.types.is_string_dtype(dtype) and not pd.api.types.is_object_dtype(dtype)
    if DATETIME64.match(inner):
        return pd.api.types.is_datetime64_any_dtype(dtype)
    return False


def arrow_table(frame: pd.DataFrame, column_types: Dict[str, str]) -> Optional[pa.Table]:
    """
    The frame as an Arrow table to insert, when each column is plain (_plain); else None
    for insert_df. A million rows went in 2.7 times faster (0.25 s, not 0.68 s).
    """
    if not all(_plain(frame[column], column_types.get(str(column))) for column in frame):
        return None
    try:
        return pa.table({str(column): _array(frame[column]) for column in frame.columns})
    except (pa.ArrowException, TypeError, ValueError):
        return None


def _array(series: pd.Series) -> pa.Array:
    """
    A column as Arrow, with 0 under each null as insert_df writes. Arrow kept a missing
    time's NaT (the smallest int64) under its null; ClickHouse stores what is under a null,
    and clickhouse-connect crashed the process reading those rows (result_rows, 1.10.0).
    """
    dtype = series.dtype
    missing = series.isna().to_numpy()
    if not missing.any():
        return pa.Array.from_pandas(series)
    if pd.api.types.is_datetime64_any_dtype(dtype):
        zoned = isinstance(dtype, pd.DatetimeTZDtype)
        unit = dtype.unit if zoned else np.datetime_data(dtype)[0]
        values = series.array.asi8.copy()
        values[missing] = 0
        zone = str(dtype.tz) if zoned else None
        return pa.array(values, type=pa.timestamp(unit, tz=zone), mask=missing)
    if pd.api.types.is_integer_dtype(dtype) and not pd.api.types.is_bool_dtype(dtype):
        numpy_type = str(dtype).lower()
        values = series.to_numpy(dtype=numpy_type, na_value=0)
        return pa.array(values, mask=missing)
    return pa.Array.from_pandas(series)
