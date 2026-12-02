"""
What the rest shares: the query of a block's text, declared columns, and frames built and
rows written by the engine's rules (stream_sql.rs).
"""
import json
import math
import re
from typing import Any, Dict, List, Optional

REFERENCE = re.compile(r'\{\{(.*?)\}\}', re.S)
# A comparison with a subquery, which the engine's Polars SQL (the Rust crate, 0.55) does not
# run though Python's Polars does: refused here too, so the editor runs what services run.
SUBQUERY_COMPARISON = re.compile(r'(?:[<>]=?|!=|<>|=)\s*\(\s*SELECT\b', re.I)


class StreamSqlError(Exception):
    pass


def query_of(text: str) -> str:
    """The block's query: `{{ df_1 }}`, its one upstream, is `messages`."""

    def replace(match):
        name = match.group(1).strip()
        if name != 'df_1':
            raise StreamSqlError(
                f'{{{{ {name} }}}} is not available in a stream: a stream\'s SQL block reads '
                'the table messages (its upstream block\'s messages, also {{ df_1 }}) and '
                'broadcast'
            )
        return 'messages'

    query = REFERENCE.sub(replace, text).strip().rstrip(';').strip()
    if not query:
        raise StreamSqlError('the SQL block has no query')
    if SUBQUERY_COMPARISON.search(query):
        raise StreamSqlError(
            'services do not run comparisons with a subquery, such as > (SELECT ...); '
            'join the table instead: FROM messages CROSS JOIN broadcast WHERE amount > threshold'
        )
    return query


def _kind(value: Any) -> str:
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'bool'
    if isinstance(value, int):
        return 'int' if -2 ** 63 <= value < 2 ** 63 else 'float'
    if isinstance(value, float):
        return 'float'
    if isinstance(value, str):
        return 'text'
    return 'json'


def _merge(a: str, b: str) -> str:
    if a == 'null':
        return b
    if b == 'null' or a == b:
        return a
    if {a, b} == {'int', 'float'}:
        return 'float'
    return 'json'


def _text(value: Any) -> Optional[str]:
    """A value of a String column: text as it is, other values as their JSON text."""
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


TYPES = {'text': 'text', 'integer': 'int', 'float': 'float', 'boolean': 'bool', 'json': 'json'}


def columns_of(configuration: Optional[Dict]) -> Dict[str, str]:
    """The columns a SQL block declares (configuration `columns`), name to kind."""
    columns = (configuration or {}).get('columns')
    if columns is None:
        return {}
    if not isinstance(columns, dict):
        raise StreamSqlError('columns maps each column to its type, such as {amount: float}')
    declared = {}
    for name, kind in columns.items():
        if kind not in TYPES:
            raise StreamSqlError(
                f'column {name} is {kind!r}: a type is text, integer, float, boolean or json')
        declared[str(name)] = TYPES[kind]
    return declared


def _cast(value: Any, kind: str) -> Any:
    """A value of a declared column: None when it does not fit, as the engine reads it."""
    if value is None:
        return None
    if kind == 'int':
        fits = isinstance(value, int) and not isinstance(value, bool) and \
            -2 ** 63 <= value < 2 ** 63
        return value if fits else None
    if kind == 'float':
        return float(value) if isinstance(value, (int, float)) and \
            not isinstance(value, bool) else None
    if kind == 'bool':
        return value if isinstance(value, bool) else None
    return value


def _frame(objects: List[Dict], declared: Optional[Dict[str, str]] = None):
    import polars as pl

    declared = declared or {}
    names: List[str] = []
    for item in objects:
        for name in item:
            if name not in names:
                names.append(name)
    names += [name for name in declared if name not in names]
    columns = []
    for name in names:
        cells = [item.get(name) for item in objects]
        kind = declared.get(name)
        if kind is not None:
            cells = [_cast(c, kind) for c in cells]
        else:
            kind = 'null'
            for cell in cells:
                kind = _merge(kind, _kind(cell))
        if kind == 'null':
            columns.append(pl.Series(name, [None] * len(cells), dtype=pl.Null))
        elif kind == 'bool':
            columns.append(pl.Series(name, cells, dtype=pl.Boolean))
        elif kind == 'int':
            columns.append(pl.Series(name, cells, dtype=pl.Int64))
        elif kind == 'float':
            columns.append(pl.Series(
                name, [None if c is None else float(c) for c in cells], dtype=pl.Float64,
            ))
        else:
            columns.append(pl.Series(name, [_text(c) for c in cells], dtype=pl.String))
    return pl.DataFrame(columns, height=len(objects))


def _value(value: Any) -> Any:
    """A row's value as a message holds it: a float that is not finite is None, and types
    JSON has none of (dates, lists) are their text."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if value is None or isinstance(value, (bool, int, str)):
        return value
    return str(value)
