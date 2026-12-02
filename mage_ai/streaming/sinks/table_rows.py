"""
What the table sinks (Iceberg, Delta) share: a batch's messages as rows, a new table's columns
inferred from its first rows, and rows as a table's Arrow columns. The engine's table sinks
read messages the same way.
"""
import json
from typing import Dict, List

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


def arrow_rows(rows: List[Dict], schema):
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
        try:
            arrays.append(pa.array(values, type=column.type))
        except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError):
            # Text such as timestamps and decimals: Arrow's cast reads them.
            arrays.append(pa.array(
                [None if v is None else str(v) for v in values], type=pa.string(),
            ).cast(column.type))
    return pa.Table.from_arrays(arrays, schema=schema)
