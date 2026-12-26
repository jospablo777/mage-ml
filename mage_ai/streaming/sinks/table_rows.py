"""
What the table sinks (Iceberg, Delta) share: a batch's messages as rows, a new table's columns
inferred from its first rows, and rows as a table's Arrow columns. The engine's table sinks
read messages the same way.
"""
import json
from typing import Dict, List, Optional

from mage_ai.streaming.sinks.base import MESSAGE_FORMAT_V2_KEYS

# What a column inferred from its values is.
LONG = 'long'
DOUBLE = 'double'
BOOLEAN = 'boolean'
STRING = 'string'


def object_rows(messages: List, sink: str) -> List[Dict]:
    """The messages' JSON objects (a v2 message's data)."""
    rows = []
    for message in messages:
        data = message
        if isinstance(message, dict) and set(message) == MESSAGE_FORMAT_V2_KEYS:
            data = message['data']
        if not isinstance(data, dict):
            raise ValueError(f'{sink}: a message is not a JSON object; tables take objects.')
        rows.append(data)
    return rows


def _kind(value) -> str:
    if isinstance(value, bool):
        return BOOLEAN
    if isinstance(value, int):
        return LONG
    if isinstance(value, float):
        return DOUBLE
    return STRING


def inferred_columns(rows: List[Dict], declared: Dict, sink: str) -> Dict[str, str]:
    """
    Each column's kind, in the order fields first appear: integers are long, other numbers
    double, then booleans, and text for the rest and for fields whose values disagree. A
    declared column the rows lack is added as text (its declared type replaces it).
    """
    seen: Dict[str, str] = {}
    for row in rows:
        for name, value in row.items():
            if value is None:
                continue
            kind = _kind(value)
            known = seen.get(name)
            if known is None or known == kind:
                seen[name] = kind
            elif {known, kind} == {LONG, DOUBLE}:
                seen[name] = DOUBLE
            else:
                seen[name] = STRING
    for name in declared:
        seen.setdefault(name, STRING)
    if not seen:
        raise ValueError(f'{sink}: the first messages have no fields to make the columns of.')
    return seen


# What a number in a time column counts since 1970 (`timestamp_unit`), in nanoseconds.
TIMESTAMP_UNITS = {'s': 1_000_000_000, 'ms': 1_000_000, 'us': 1_000, 'ns': 1}


def check_timestamp_unit(unit: Optional[str], sink: str) -> None:
    if unit is not None and unit not in TIMESTAMP_UNITS:
        raise ValueError(
            f'{sink} timestamp_unit is s, ms, us or ns (what a number in a timestamp column '
            f'counts since 1970), not {unit}.'
        )


def _times(values: List, column, unit: Optional[str], sink: str) -> List:
    """
    A date or timestamp column's values with its numbers as times. Arrow takes a number for
    the column's own unit (microseconds), so without `timestamp_unit` one is refused.
    """
    from datetime import datetime, timedelta, timezone

    import pyarrow as pa

    found = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            found.append(value)
            continue
        if unit is None:
            raise ValueError(
                f'{sink}: column {column.name} is a time and a message has the number {value}, '
                "which does not say what it counts. Set timestamp_unit in the sink's settings "
                "(ms for a Kafka message's time), or send ISO 8601 text."
            )
        nanos = TIMESTAMP_UNITS[unit]
        micros = value * nanos // 1000 if isinstance(value, int) else round(value * nanos / 1000)
        time = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)
        found.append(time.date() if pa.types.is_date(column.type) else time.isoformat())
    return found


def arrow_rows(rows: List[Dict], schema, sink: str = 'The table sink',
               timestamp_unit: Optional[str] = None):
    """
    The rows as a pyarrow table of `schema`: fields it does not have are left out, columns a
    row does not have are null, and text columns take other values as their JSON text.
    """
    import pyarrow as pa

    arrays = []
    for column in schema:
        values = [row.get(column.name) for row in rows]
        if (pa.types.is_string(column.type) or pa.types.is_large_string(column.type)
                or pa.types.is_string_view(column.type)):
            # Other values as their JSON text (true, 2.5, [1]), as the engine writes them.
            values = [v if v is None or isinstance(v, str) else json.dumps(v) for v in values]
            arrays.append(pa.array(values, type=column.type))
            continue
        if pa.types.is_timestamp(column.type) or pa.types.is_date(column.type):
            values = _times(values, column, timestamp_unit, sink)
        try:
            arrays.append(pa.array(values, type=column.type))
        except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError):
            # Text such as timestamps and decimals: Arrow's cast reads them.
            arrays.append(pa.array(
                [None if v is None else str(v) for v in values], type=pa.string(),
            ).cast(column.type))
    return pa.Table.from_arrays(arrays, schema=schema)
