"""
ClickHouse column types for the tables ClickHouse.export creates, and the values it
inserts into them.

The exporter mapped only numpy int64 to an integer: nullable Int64, int32 and uint64
columns became String, and uint64 values failed to insert. Dates, decimals and UUIDs
became String and failed too, and datetimes became DateTime64(3), which dropped their
microseconds.
"""
import datetime
import decimal
import ipaddress
import json
import math
import uuid
from typing import Any, List, Optional

import numpy as np
import pandas as pd

# ClickHouse Decimal holds up to 76 digits.
MAX_DECIMAL_PRECISION = 76
DATETIME_PRECISION = {'s': 0, 'ms': 3, 'us': 6, 'ns': 9}
INTEGER_TYPES = {
    'int8': 'Int8', 'int16': 'Int16', 'int32': 'Int32', 'int64': 'Int64',
    'uint8': 'UInt8', 'uint16': 'UInt16', 'uint32': 'UInt32', 'uint64': 'UInt64',
}


def _zone(tz: Any) -> str:
    """
    The ClickHouse time zone of a column's zone: its IANA name, else UTC. A column in
    America/Chicago was created as DateTime64(6, 'UTC'), the same instants shown in another
    zone (CH-B2). A fixed offset has no name ClickHouse knows.
    """
    name = getattr(tz, 'key', None) or getattr(tz, 'zone', None) or str(tz or '')
    if not name or name.startswith(('UTC+', 'UTC-', '+', '-')) or name == 'tzutc()':
        return 'UTC'
    return name.replace("'", '')


def quote(name: str) -> str:
    """A ClickHouse identifier. Names with spaces or keywords failed to parse."""
    return '`' + str(name).replace('\\', '\\\\').replace('`', '\\`') + '`'


def _is_missing(value: Any) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    return isinstance(value, float) and math.isnan(value)


def _integer_type(values: List[int]) -> str:
    smallest, largest = min(values), max(values)
    for bits in (64, 128, 256):
        if smallest >= 0 and largest < 2**bits and largest >= 2**(bits - 1):
            return f'UInt{bits}'
        if -(2**(bits - 1)) <= smallest and largest < 2**(bits - 1):
            return f'Int{bits}'
    return 'String'


def _decimal_type(values: List[decimal.Decimal]) -> str:
    finite = [v for v in values if v.is_finite()]
    if len(finite) != len(values) or not finite:
        # ClickHouse decimals have no NaN or infinity.
        return 'String'
    scale = max(0, max(-v.as_tuple().exponent for v in finite))
    integer_digits = max(
        max(len(v.as_tuple().digits) + v.as_tuple().exponent, 1) for v in finite
    )
    precision = max(integer_digits + scale, 1)
    if precision > MAX_DECIMAL_PRECISION:
        return 'String'
    return f'Decimal({precision}, {scale})'


def _object_type(values: List[Any]) -> str:
    present = [v for v in values if not _is_missing(v)]
    if not present:
        return 'String'
    if all(isinstance(v, (bool, np.bool_)) for v in present):
        return 'Bool'
    if all(isinstance(v, (int, np.integer)) and not isinstance(v, bool) for v in present):
        return _integer_type([int(v) for v in present])
    if all(isinstance(v, (float, np.floating)) for v in present):
        return 'Float64'
    if all(isinstance(v, decimal.Decimal) for v in present):
        return _decimal_type(present)
    if all(isinstance(v, datetime.datetime) for v in present):
        if all(v.tzinfo is not None for v in present):
            zones = {_zone(v.tzinfo) for v in present}
            return f"DateTime64(6, '{zones.pop() if len(zones) == 1 else 'UTC'}')"
        if all(v.tzinfo is None for v in present):
            return 'DateTime64(6)'
        return 'String'
    if all(isinstance(v, datetime.date) and not isinstance(v, datetime.datetime)
           for v in present):
        return 'Date32'
    if all(isinstance(v, uuid.UUID) for v in present):
        return 'UUID'
    # Addresses read from IPv4 and IPv6 columns; they were String columns of their text.
    if all(isinstance(v, ipaddress.IPv4Address) for v in present):
        return 'IPv4'
    if all(isinstance(v, ipaddress.IPv6Address) for v in present):
        return 'IPv6'
    if len(present) == len(values):
        # Lists and dicts with no null among them: ClickHouse arrays and maps cannot be
        # Nullable, so a column with a null stays JSON text (CH-B3).
        composite = _composite_type(present)
        if composite:
            return composite
    # Strings, bytes, and lists and dicts, which are written as JSON text.
    return 'String'



def _element_type(values: List[Any], depth: int = 0) -> Optional[str]:
    """The ClickHouse type of the elements of lists or values of maps, or None."""
    present = [v for v in values if not _is_missing(v)]
    if depth > 3:
        return None
    if not present:
        inner = 'String'
    elif all(isinstance(v, (list, tuple, np.ndarray)) for v in present):
        if len(present) != len(values):
            return None
        inner = _element_type([e for v in present for e in list(v)], depth + 1)
        return f'Array({inner})' if inner else None
    elif all(isinstance(v, (bool, np.bool_)) for v in present):
        inner = 'Bool'
    elif all(isinstance(v, (int, np.integer)) and not isinstance(v, (bool, np.bool_))
             for v in present):
        inner = _integer_type([int(v) for v in present])
    elif all(isinstance(v, (int, float, np.integer, np.floating))
             and not isinstance(v, (bool, np.bool_)) for v in present):
        inner = 'Float64'
    elif all(isinstance(v, str) for v in present):
        inner = 'String'
    else:
        return None
    return f'Nullable({inner})' if len(present) != len(values) else inner


def _tuple_type(present: List[Any]) -> Optional[str]:
    """Tuple(T1, T2, ...) for Python tuples of one length, as read from Tuple columns; they
    were JSON text, or arrays when their elements shared a type (CH-2). None otherwise."""
    if not all(isinstance(v, tuple) for v in present):
        return None
    lengths = {len(v) for v in present}
    if len(lengths) != 1 or 0 in lengths:
        return None
    parts = [_element_type([v[at] for v in present]) for at in range(lengths.pop())]
    if any(part is None for part in parts):
        return None
    return f'Tuple({", ".join(parts)})'


def _composite_type(present: List[Any]) -> Optional[str]:
    tuple_type = _tuple_type(present)
    if tuple_type:
        return tuple_type
    if all(isinstance(v, (list, tuple, np.ndarray)) for v in present):
        inner = _element_type([e for v in present for e in list(v)])
        return f'Array({inner})' if inner else None
    if all(isinstance(v, dict) for v in present) and \
            all(isinstance(k, str) for v in present for k in v):
        inner = _element_type([e for v in present for e in v.values()])
        return f'Map(String, {inner})' if inner else None
    return None


def column_type(series: pd.Series) -> str:
    """The ClickHouse type of a column of a pandas frame, without Nullable."""
    dtype = series.dtype
    if isinstance(dtype, pd.CategoricalDtype):
        return 'String'
    if pd.api.types.is_bool_dtype(dtype):
        return 'Bool'
    name = str(dtype).lower()
    if name in INTEGER_TYPES:
        return INTEGER_TYPES[name]
    if name == 'float32':
        return 'Float32'
    if pd.api.types.is_float_dtype(dtype):
        return 'Float64'
    if isinstance(dtype, pd.DatetimeTZDtype):
        return f"DateTime64({DATETIME_PRECISION.get(dtype.unit, 6)}, '{_zone(dtype.tz)}')"
    if pd.api.types.is_datetime64_dtype(dtype):
        unit = np.datetime_data(dtype)[0]
        return f'DateTime64({DATETIME_PRECISION.get(unit, 6)})'
    if pd.api.types.is_timedelta64_dtype(dtype):
        # ClickHouse has no duration type; durations are stored as microseconds.
        return 'Int64'
    if isinstance(dtype, pd.ArrowDtype):
        return _object_type(series.tolist())
    if pd.api.types.is_string_dtype(dtype) and not pd.api.types.is_object_dtype(dtype):
        return 'String'
    return _object_type(series.tolist())


def nullable(clickhouse_type: str) -> str:
    if clickhouse_type.startswith(('Array(', 'Map(', 'Tuple(')):
        # Arrays, maps and tuples cannot be Nullable in ClickHouse.
        return clickhouse_type
    return f'Nullable({clickhouse_type})'


def _json_value(value: Any) -> Any:
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, np.generic):
        return value.item()
    return str(value)


def _plain_value(value: Any) -> Any:
    """Arrays and numpy scalars, nested too, as Python lists and values."""
    if isinstance(value, np.ndarray):
        return [_plain_value(v) for v in value.tolist()]
    if isinstance(value, (list, tuple)):
        return [_plain_value(v) for v in value]
    if isinstance(value, dict):
        return {k: _plain_value(v) for k, v in value.items()}
    if isinstance(value, np.generic):
        return value.item()
    if _is_missing(value):
        return None
    return value


def values_for_insert(series: pd.Series, clickhouse_type: Optional[str]) -> pd.Series:
    """The values of a column as clickhouse-connect inserts them into clickhouse_type."""
    if clickhouse_type is None:
        return series
    if isinstance(series.dtype, pd.ArrowDtype):
        # clickhouse-connect cannot insert pyarrow-backed columns, such as the dates of a
        # Polars frame.
        series = pd.Series(
            [None if _is_missing(v) else v for v in series.tolist()],
            index=series.index,
            dtype=object,
        )
    if clickhouse_type.startswith(('Array(', 'Map(')):
        # Lists and dicts as they are (an array as a list); a null, which these columns
        # cannot hold, as an empty one (CH-B3).
        empty = [] if clickhouse_type.startswith('Array(') else {}
        return pd.Series(
            [empty if _is_missing(v) else _plain_value(v) for v in series.tolist()],
            index=series.index,
            dtype=object,
        )
    if clickhouse_type.startswith('Tuple('):
        # Tuples as tuples of plain values (a Tuple column has no null).
        return pd.Series(
            [tuple(_plain_value(e) for e in v) for v in series.tolist()],
            index=series.index,
            dtype=object,
        )
    if pd.api.types.is_timedelta64_dtype(series.dtype) and 'Int64' in clickhouse_type:
        return pd.Series(
            [None if _is_missing(v) else int(v / pd.Timedelta(microseconds=1)) for v in series],
            index=series.index,
            dtype=object,
        )
    is_text = pd.api.types.is_string_dtype(series.dtype) \
        and not pd.api.types.is_object_dtype(series.dtype)
    if 'String' in clickhouse_type and not is_text and _all_bytes(series):
        # Bytes go in as they are: a String column holds any bytes. They were written as
        # hex text, so FixedString values read and exported came back as '616263' (CH-B1).
        return pd.Series(
            [None if _is_missing(v) else bytes(v) for v in series.tolist()],
            index=series.index,
            dtype=object,
        )
    if 'String' in clickhouse_type and not is_text:
        # Any value goes into a String column as text. Only lists and dicts were
        # converted, so an integer column appended to a String column, which a first
        # batch whose values were all missing had created, failed to insert. A list
        # keeps None; Series.map made it NaN, which would be inserted as text.
        return pd.Series(
            [None if _is_missing(v) else _text(v) for v in series.tolist()],
            index=series.index,
            dtype=object,
        )
    return series


def _all_bytes(series: pd.Series) -> bool:
    present = [v for v in series.tolist() if not _is_missing(v)]
    return bool(present) and all(isinstance(v, (bytes, bytearray)) for v in present)


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple, np.ndarray)):
        return json.dumps(value, default=_json_value, ensure_ascii=False)
    if isinstance(value, (bool, np.bool_)):
        return 'true' if value else 'false'
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, np.generic):
        return str(value.item())
    return str(value)
