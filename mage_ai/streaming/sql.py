"""
A stream's SQL block in the editor: the same query on the same tables as the engine runs it
(pipeline_services/service/crates/service/src/stream_sql.rs), with Python's Polars SQL.

The batch's messages are the table `messages` (Mage's `{{ df_1 }}` too), one row per JSON
object; the stream's broadcast values, when there are any, the one-row table `broadcast`.
A query that groups by a window of event time (GROUP BY key, TUMBLE(INTERVAL '1 minute'))
is a window block (window_of), and a MATCH_RECOGNIZE query a pattern block (pattern_of): the
engine keeps their state across batches, and they run where windows run, in exported
services and the Run tab. A temporal join (JOIN products_history FOR SYSTEM_TIME AS OF
o.ordered_at AS p) reads a PostgreSQL history (temporal_of): the engine's lookup in services,
and here Histories, with the same queries, through the block's io_config.yaml profile.

Frames are built and rows written by the engine's rules (stream_sql.rs): a column per field
in the order fields first appear, typed by its values (Boolean, Int64, Float64, String;
mixed types and nested values as their JSON text), and rows in the query's column order.
The block's configuration `columns` declares some ({amount: float, card: text}): always
there, of that type, null where a message has none or one that does not fit.
"""
import json
import math
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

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


def run(text: str, messages: List, broadcast: Optional[Dict] = None,
        columns: Optional[Dict] = None, histories: Optional['Histories'] = None) -> List[Dict]:
    """The query's rows, as messages, for a batch of JSON objects; `histories` reads the
    tables of its temporal joins."""
    import polars as pl

    query = query_of(text)
    if window_of(text) is not None:
        raise StreamSqlError(
            'a query that groups by a window runs in the engine, as window blocks do: in '
            'exported services and the Run tab, not in MageML\'s own streaming'
        )
    if pattern_of(text) is not None:
        raise StreamSqlError(
            'a MATCH_RECOGNIZE query runs in the engine, as pattern blocks do: in exported '
            'services and the Run tab, not in MageML\'s own streaming'
        )
    temporal = temporal_of(text)
    if temporal is not None and histories is None:
        raise StreamSqlError(
            'a temporal join reads its history in PostgreSQL, through the block\'s '
            'io_config.yaml profile; this run has no connection for it'
        )
    for message in messages:
        if not isinstance(message, dict):
            raise StreamSqlError(
                f'a SQL block reads JSON objects, a row each; a message is {message!r}'
            )
    if not messages:
        return []
    frame = _frame(messages, columns_of(dict(columns=columns)) if columns else None)
    if temporal is not None:
        # As the engine runs it (stream_sql.rs run_with): each join a table of the rows found
        # for the messages, linked by their index, which the output loses.
        query = temporal['query']
        frame = frame.with_columns(pl.Series(JOIN_ROW, range(len(messages)), dtype=pl.Int64))
    context = pl.SQLContext(messages=frame)
    for join in (temporal or {}).get('joins', []):
        declared = {JOIN_ROW: 'int'}
        for name, data_type in histories.columns(join['history']):
            declared[name] = _kind_of_type(data_type)
        found = histories.rows(join, messages)
        context.register(join['name'], _frame(
            [{JOIN_ROW: index, **row} for index, row in enumerate(found) if row is not None],
            declared,
        ))
    if broadcast:
        context.register('broadcast', _frame([dict(broadcast)]))
    try:
        out = context.execute(query).collect()
    except Exception as error:
        if temporal is None or 'no column named' not in str(error):
            raise
        # As the engine says it (stream_sql.rs named): the columns each history has.
        named = ''.join(
            f'; {join["history"]} has the columns '
            + ', '.join(name for name, _ in histories.columns(join['history']))
            for join in temporal['joins']
        )
        raise StreamSqlError(f'{str(error).splitlines()[0]}{named}') from error
    if temporal is not None:
        # The link, and its copies a SELECT * of several tables names `__mage_row:p`.
        out = out.drop([name for name in out.columns if name.startswith(JOIN_ROW)])
    return [{name: _value(v) for name, v in row.items()} for row in out.iter_rows(named=True)]


WINDOWS = {'TUMBLE': 'tumbling', 'HOP': 'hopping', 'SESSION_WINDOW': 'session'}
# A window call; SESSION is a keyword to sqlglot, so it is read as SESSION_WINDOW.
WINDOW_CALL = re.compile(r'\b(TUMBLE|HOP|SESSION)\s*\(', re.I)
SESSION_CALL = re.compile(r'\bSESSION\s*\(', re.I)
UNITS = {
    'MILLISECOND': 0.001, 'SECOND': 1, 'MINUTE': 60, 'HOUR': 3600, 'DAY': 86400,
}
AGGREGATES = {'Sum': 'sum', 'Min': 'min', 'Max': 'max', 'Avg': 'avg'}


def _seconds(interval) -> float:
    from sqlglot import exp

    if isinstance(interval, exp.Interval):
        amount = interval.this.name if interval.this is not None else ''
        unit = (interval.unit.name if interval.unit is not None else '').upper()
        if not unit and ' ' in amount:
            amount, unit = amount.split(None, 1)
        unit = unit.upper().rstrip('S')
        try:
            return float(amount) * UNITS[unit]
        except (KeyError, ValueError):
            pass
    raise StreamSqlError(
        f'{interval.sql() if interval is not None else "nothing"} is not a window length: '
        "write INTERVAL '1 minute', INTERVAL '30 seconds' or INTERVAL '2 hours'"
    )


def _field(column) -> str:
    """A column as a message field: user.id reaches into objects, as window keys do."""
    return '.'.join(part.name for part in column.parts)


def window_of(text: str) -> Optional[Dict]:
    """
    A query that groups by a window of event time, as a window block's settings (the YAML
    window: of export._window_spec, with key_as); None for a query that is not one:

        SELECT card_id, count(*) AS payments, sum(amount) AS total,
               count(DISTINCT shop_id) AS shops
        FROM messages
        GROUP BY card_id, TUMBLE(INTERVAL '1 minute')

    TUMBLE(size), HOP(size, slide), SESSION(gap); count(*), count(DISTINCT f), sum, min,
    max and avg of a field, each named with AS. A window aggregates what reaches it: filter
    in a SQL block before it.
    """
    import sqlglot
    from sqlglot import exp

    query = query_of(text)
    if not WINDOW_CALL.search(query):
        return None
    try:
        tree = sqlglot.parse_one(SESSION_CALL.sub('SESSION_WINDOW(', query))
    except sqlglot.errors.ParseError as error:
        raise StreamSqlError(f'the windowed query does not parse: {error}') from None
    if not isinstance(tree, exp.Select) or not tree.args.get('group'):
        return None
    group = tree.args['group'].expressions
    windows = [g for g in group if isinstance(g, exp.Anonymous)
               and str(g.this).upper() in WINDOWS]
    if not windows:
        return None
    if len(windows) > 1:
        raise StreamSqlError('a windowed query groups by one window')
    for clause in ('where', 'having', 'order', 'limit', 'joins', 'distinct', 'qualify'):
        if tree.args.get(clause):
            raise StreamSqlError(
                f'a windowed query has no {clause.upper()}: a window aggregates every message '
                'that reaches it, so filter or join in a SQL block before it'
            )
    source = tree.args.get('from') or tree.args.get('from_')
    if source is None or not isinstance(source.this, exp.Table) or \
            source.this.name != 'messages':
        raise StreamSqlError('a windowed query reads messages (or {{ df_1 }})')
    keys = [g for g in group if g is not windows[0]]
    if len(keys) > 1 or (keys and not isinstance(keys[0], exp.Column)):
        raise StreamSqlError('a windowed query groups by the window and at most one field')
    key = _field(keys[0]) if keys else None

    call = windows[0]
    kind = WINDOWS[str(call.this).upper()]
    lengths = [_seconds(a) for a in call.expressions]
    expected = 2 if kind == 'hopping' else 1
    if len(lengths) != expected:
        raise StreamSqlError(
            'TUMBLE(size), HOP(size, slide) and SESSION(gap) take INTERVAL lengths, such as '
            "TUMBLE(INTERVAL '1 minute')"
        )
    window = dict(key=key, type=kind)
    if kind == 'tumbling':
        window['size_seconds'] = lengths[0]
    elif kind == 'hopping':
        window['size_seconds'], window['slide_seconds'] = lengths
    else:
        window['gap_seconds'] = lengths[0]

    aggregates: Dict = {}
    for item in tree.expressions:
        name = item.alias_or_name
        value = item.this if isinstance(item, exp.Alias) else item
        if isinstance(value, exp.Column):
            if key is not None and _field(value) == key:
                window['key_as'] = name
                continue
            if _field(value) in ('window_start', 'window_end') and name == _field(value):
                continue
            raise StreamSqlError(
                f'{value.sql()} is neither the window\'s key nor an aggregate: a window '
                'gives its key, window_start, window_end and its aggregates'
            )
        if not isinstance(item, exp.Alias):
            raise StreamSqlError(f'name {item.sql()} with AS, such as count(*) AS payments')
        if isinstance(value, exp.Count):
            inner = value.this
            if isinstance(inner, exp.Star):
                aggregates[name] = 'count'
                continue
            if isinstance(inner, exp.Distinct) and len(inner.expressions) == 1 \
                    and isinstance(inner.expressions[0], exp.Column):
                aggregates[name] = dict(distinct=_field(inner.expressions[0]))
                continue
        function = AGGREGATES.get(type(value).__name__)
        if function and isinstance(value.this, exp.Column):
            aggregates[name] = {function: _field(value.this)}
            continue
        raise StreamSqlError(
            f'{value.sql()} is not a window aggregate: count(*), count(DISTINCT field), and '
            'sum, min, max or avg of a field'
        )
    if not aggregates:
        raise StreamSqlError('a windowed query has at least one aggregate, such as '
                             'count(*) AS payments')
    window['aggregate'] = aggregates
    return window


MATCH_RECOGNIZE = re.compile(r'\bMATCH_RECOGNIZE\b', re.I)
# Flink's WITHIN after PATTERN (...), which sqlglot does not read: taken out before parsing.
WITHIN = re.compile(
    r'(\bPATTERN\s*\((?:[^()]|\([^()]*\))*\))\s*WITHIN\s+(INTERVAL\s+\'[^\']*\'(?:\s+[A-Za-z]+)?)',
    re.I,
)
# A variable, n times ({n}), n or more ({n,}, + and *), or at most once (?, {0,1}).
PATTERN_TERM = re.compile(
    r'\s*([A-Za-z_][A-Za-z0-9_]*)(?:\{\s*(\d+)\s*(,)?\s*(\d+)?\s*\}|([+*?]))?\s*'
)
COMPARISONS = {'EQ': 'eq', 'NEQ': 'ne', 'LT': 'lt', 'LTE': 'le', 'GT': 'gt', 'GTE': 'ge'}
FLIPPED = {'eq': 'eq', 'ne': 'ne', 'lt': 'gt', 'le': 'ge', 'gt': 'lt', 'ge': 'le'}
MEASURE_FUNCTIONS = {
    'First': 'first', 'Last': 'last', 'Sum': 'sum', 'Min': 'min', 'Max': 'max', 'Avg': 'avg',
    'Count': 'count',
}


def _literal(value):
    """A literal's value; StreamSqlError for anything else."""
    from sqlglot import exp

    if isinstance(value, exp.Boolean):
        return bool(value.this)
    if isinstance(value, exp.Neg) and isinstance(value.this, exp.Literal) \
            and not value.this.is_string:
        return -_literal(value.this)
    if isinstance(value, exp.Literal):
        if value.is_string:
            return value.this
        number = float(value.this)
        return int(number) if number.is_integer() and '.' not in value.this \
            and 'e' not in value.this.lower() else number
    raise StreamSqlError(
        f'{value.sql()} is not a value: a pattern compares a field with a number, a text, '
        'TRUE or FALSE'
    )


def _variable_field(column, variable: str, variables: Dict[str, str]) -> str:
    """A DEFINE column as a field of the variable's own event: S.amount or amount."""
    parts = [part.name for part in column.parts]
    if len(parts) > 1 and parts[0].upper() in variables:
        if parts[0].upper() != variable.upper():
            raise StreamSqlError(
                f'{column.sql()} in the definition of {variable} reads another variable\'s '
                'row; a definition tests its own event against values'
            )
        parts = parts[1:]
    return '.'.join(parts)


def _define(condition, variable: str, variables: Dict[str, str]) -> Dict:
    """A DEFINE condition as a pattern step's where: tests joined by AND."""
    from sqlglot import exp

    where: Dict[str, Dict] = {}

    def add(field: str, op: str, value) -> None:
        tests = where.setdefault(field, {})
        if op in tests:
            raise StreamSqlError(f'{variable} tests {field} twice with the same comparison')
        tests[op] = value

    parts = condition.flatten() if isinstance(condition, exp.And) else [condition]
    for part in parts:
        if isinstance(part, exp.Paren):
            part = part.this
        name = type(part).__name__.upper()
        if name in COMPARISONS:
            left, right = part.this, part.expression
            op = COMPARISONS[name]
            if not isinstance(left, exp.Column) and isinstance(right, exp.Column):
                left, right, op = right, left, FLIPPED[op]
            if isinstance(left, exp.Column) and isinstance(right, exp.Null):
                raise StreamSqlError(f'{part.sql()} is never true: write IS NULL or IS NOT NULL')
            if isinstance(left, exp.Column) and not isinstance(right, exp.Column):
                add(_variable_field(left, variable, variables), op, _literal(right))
                continue
        elif isinstance(part, exp.Is) and isinstance(part.this, exp.Column) \
                and isinstance(part.expression, exp.Null):
            add(_variable_field(part.this, variable, variables), 'exists', False)
            continue
        elif isinstance(part, exp.Not) and isinstance(part.this, exp.Is) \
                and isinstance(part.this.this, exp.Column) \
                and isinstance(part.this.expression, exp.Null):
            add(_variable_field(part.this.this, variable, variables), 'exists', True)
            continue
        elif isinstance(part, exp.In) and isinstance(part.this, exp.Column) \
                and part.expressions and not part.args.get('query'):
            add(_variable_field(part.this, variable, variables), 'in',
                [_literal(v) for v in part.expressions])
            continue
        raise StreamSqlError(
            f'{part.sql()} in the definition of {variable} is not a test the engine runs: a '
            'definition joins with AND comparisons of a field with a value (=, <>, <, <=, >, '
            '>=), IN (values), IS NULL and IS NOT NULL'
        )
    return where


def _measure(item, variables: Dict[str, str]):
    """A MEASURES item as a pattern measure: pattern_end, or {how: 'STEP.field'}."""
    from sqlglot import exp

    value = item.this if isinstance(item, exp.Alias) else item
    if isinstance(value, exp.Anonymous) and str(value.this).upper() == 'MATCH_ROWTIME' \
            and not value.expressions:
        return 'pattern_end'
    how = 'last'
    if type(value).__name__ in MEASURE_FUNCTIONS and isinstance(value.this, exp.Column):
        how = MEASURE_FUNCTIONS[type(value).__name__]
        value = value.this
    if isinstance(value, exp.Column):
        parts = value.parts
        if len(parts) > 1 and parts[0].name.upper() in variables:
            step = variables[parts[0].name.upper()]
            if isinstance(value.this, exp.Star):
                if how == 'count':
                    return dict(count=step)
            else:
                return {how: '.'.join([step] + [part.name for part in parts[1:]])}
    raise StreamSqlError(
        f'{value.sql()} is not a measure: a measure reads a variable\'s events, such as '
        'L.amount (its last event), FIRST(S.amount), LAST, SUM, MIN, MAX, AVG, COUNT(S.*), '
        'COUNT(S.field), or MATCH_ROWTIME()'
    )


def pattern_of(text: str) -> Optional[Dict]:
    """
    A MATCH_RECOGNIZE query as a pattern block's settings (the YAML pattern: of
    export._pattern_spec) and the column it orders by; None for a query that is not one:

        SELECT * FROM messages MATCH_RECOGNIZE (
          PARTITION BY card_id
          ORDER BY created_at
          MEASURES FIRST(S.amount) AS small_amount, L.amount AS large_amount,
                   MATCH_ROWTIME() AS matched_at
          ONE ROW PER MATCH
          AFTER MATCH SKIP PAST LAST ROW
          PATTERN (S L) WITHIN INTERVAL '10' MINUTE
          DEFINE S AS amount < 1, L AS amount > 500
        )

    The engine's pattern steps: each variable once in order, n times (S{3}), n or more (S+,
    S*, S{3,}: every further event that meets it, until the next variable's), or at most
    once (S?), other events
    allowed between them; definitions joined by AND; a variable without one meets every
    event. Matches in progress are kept for WITHIN, which a query names.
    """
    import sqlglot
    from sqlglot import exp

    query = query_of(text)
    if not MATCH_RECOGNIZE.search(query):
        return None
    within = WITHIN.search(query)
    if within is None:
        raise StreamSqlError(
            "a pattern names how long a match may take, after PATTERN (...): WITHIN "
            "INTERVAL '10' MINUTE; matches in progress are kept that long"
        )
    seconds = _seconds(sqlglot.parse_one(within.group(2)))
    query = query[:within.start()] + within.group(1) + query[within.end():]
    try:
        tree = sqlglot.parse_one(query, read='snowflake')
    except sqlglot.errors.ParseError as error:
        raise StreamSqlError(f'the MATCH_RECOGNIZE query does not parse: {error}') from None
    recognize = tree.find(exp.MatchRecognize)
    if not isinstance(tree, exp.Select) or recognize is None:
        raise StreamSqlError('a pattern query is SELECT ... FROM messages MATCH_RECOGNIZE (...)')
    for clause in ('where', 'group', 'having', 'order', 'limit', 'joins', 'distinct'):
        if tree.args.get(clause):
            raise StreamSqlError(
                f'a MATCH_RECOGNIZE query has no {clause.upper()} of its own: filter in a SQL '
                'block before it, or after it on its matches'
            )
    source = tree.args.get('from') or tree.args.get('from_')
    if source is None or not isinstance(source.this, exp.Table) or \
            source.this.name != 'messages':
        raise StreamSqlError('a MATCH_RECOGNIZE query reads messages (or {{ df_1 }})')

    rows = recognize.args.get('rows')
    if rows is not None and ' '.join(rows.name.upper().split()) != 'ONE ROW PER MATCH':
        raise StreamSqlError(f'{rows.name} is not built: a pattern gives ONE ROW PER MATCH')
    after = recognize.args.get('after')
    if after is not None and \
            ' '.join(after.name.upper().split()) != 'AFTER MATCH SKIP PAST LAST ROW':
        raise StreamSqlError(
            f'{after.name} is not built: a match found drops the key\'s other matches in '
            'progress, AFTER MATCH SKIP PAST LAST ROW'
        )

    partition = recognize.args.get('partition_by') or []
    if len(partition) > 1 or (partition and not isinstance(partition[0], exp.Column)):
        raise StreamSqlError('a pattern is partitioned by at most one field')
    order = recognize.args.get('order')
    ordered = order.expressions if order is not None else []
    if len(ordered) != 1 or not isinstance(ordered[0].this, exp.Column) or \
            ordered[0].args.get('desc'):
        raise StreamSqlError(
            'a pattern is ordered by the stream\'s event time, ascending: ORDER BY the field '
            'of the source\'s event_time'
        )

    pattern = recognize.args.get('pattern')
    text_of = pattern.name if pattern is not None else ''
    terms, at = [], 0
    while at < len(text_of):
        term = PATTERN_TERM.match(text_of, at)
        if term is None or term.end() == at:
            raise StreamSqlError(
                f'PATTERN ({text_of}) is not built: a pattern names each variable once, in '
                'order, with {n}, {n,}, {n,m}, +, * or ?, such as PATTERN (S{3,} L); '
                'alternatives and groups are not'
            )
        name, low, comma, high, sign = term.groups()
        most = None
        if sign:
            times, more = {'+': (1, True), '*': (0, True), '?': (0, False)}[sign]
        elif low is None:
            times, more = 1, False
        elif high is not None:
            times, more, most = int(low), False, int(high)
            if most < max(times, 1):
                raise StreamSqlError(
                    f'{name}{{{low},{high}}} takes at most fewer than at least: write {{n,m}} '
                    'with m at least n and above 0'
                )
            if (times, most) == (0, 1) or most == times:
                most = None
        else:
            times, more = int(low), bool(comma)
            if times == 0 and not more:
                raise StreamSqlError(f'{name}{{0}} takes no event: write {name}? or {name}*')
        terms.append((name, times, more, most))
        at = term.end()
    if not terms:
        raise StreamSqlError('a pattern names its variables, such as PATTERN (S L)')
    variables: Dict[str, str] = {}
    if terms[-1][2] or terms[-1][1] == 0 or terms[-1][3] is not None:
        raise StreamSqlError(
            f'{terms[-1][0]} is the last variable: an optional one, or one that takes more, '
            'would never end a match; follow it with another, such as PATTERN (S+ L)'
        )
    for name, _, _, _ in terms:
        if name.upper() in variables:
            raise StreamSqlError(
                f'{name} comes twice in the pattern: name each step once, or use {name}{{n}}'
            )
        variables[name.upper()] = name

    defined: Dict[str, Dict] = {}
    for item in recognize.args.get('define') or []:
        name = item.alias
        if name.upper() not in variables:
            raise StreamSqlError(f'{name} is defined and not in the pattern')
        defined[name.upper()] = _define(item.this, variables[name.upper()], variables)
    steps = []
    for name, times, more, most in terms:
        step = dict(name=name)
        if defined.get(name.upper()):
            step['where'] = defined[name.upper()]
        if times != 1:
            step['times'] = times
        if more:
            step['more'] = True
        if most is not None:
            step['at_most'] = most
        steps.append(step)

    measures: Dict = {}
    for item in recognize.args.get('measures') or []:
        # RUNNING or FINAL: one row per match reads the match as it ended either way.
        if isinstance(item, exp.MatchRecognizeMeasure):
            item = item.this
        if not isinstance(item, exp.Alias):
            raise StreamSqlError(f'name {item.sql()} with AS, such as L.amount AS large_amount')
        if item.alias in measures:
            raise StreamSqlError(f'two measures are named {item.alias}')
        measures[item.alias] = _measure(item, variables)
    if not measures:
        raise StreamSqlError('a pattern query names what a match gives in MEASURES, such as '
                             'L.amount AS large_amount')

    settings: Dict = dict(within_seconds=seconds, steps=steps)
    if partition:
        settings['key'] = _field(partition[0])
        settings['key_as'] = partition[0].name
    outputs = ([settings['key_as']] if partition else []) + list(measures)
    selected = tree.expressions
    if not (len(selected) == 1 and isinstance(selected[0], exp.Star)):
        names = []
        for item in selected:
            if not isinstance(item, exp.Column) or item.name not in outputs:
                raise StreamSqlError(
                    f'{item.sql()} is not a column of the matches: a MATCH_RECOGNIZE query '
                    f'selects * or its columns ({", ".join(outputs)})'
                )
            names.append(item.name)
        if partition and settings['key_as'] not in names:
            raise StreamSqlError(f'a pattern\'s matches have their key: select '
                                 f'{settings["key_as"]}')
        measures = {name: value for name, value in measures.items() if name in names}
    settings['measures'] = measures
    return dict(pattern=settings, order_by=_field(ordered[0].this))


SYSTEM_TIME = re.compile(r'\bFOR\s+SYSTEM_TIME\s+AS\s+OF\b', re.I)
# The column that links a temporal join's rows to their messages (service stream_sql.rs).
JOIN_ROW = '__mage_row'
NAME_TOKENS = ('VAR', 'IDENTIFIER')
JOINS_BUILT = (('', ''), ('', 'INNER'), ('LEFT', ''), ('LEFT', 'OUTER'))


def _name_end(tokens, at: int) -> int:
    """The last token of the name starting at `at`: name, or name.name."""
    while at + 2 < len(tokens) and tokens[at + 1].token_type.name == 'DOT' and \
            tokens[at + 2].token_type.name in NAME_TOKENS:
        at += 2
    return at


# Tokens that end a join's ON condition at its own depth.
CONDITION_ENDS = {
    'JOIN', 'LEFT', 'RIGHT', 'INNER', 'FULL', 'CROSS', 'OUTER', 'NATURAL', 'WHERE', 'GROUP_BY',
    'ORDER_BY', 'LIMIT', 'HAVING', 'UNION', 'EXCEPT', 'INTERSECT', 'QUALIFY', 'WINDOW',
    'SEMICOLON', 'OFFSET', 'FETCH',
}


def _condition_end(tokens, at: int) -> int:
    """The last token of the condition starting at `at`."""
    depth = 0
    for index in range(at, len(tokens)):
        kind = tokens[index].token_type.name
        if kind == 'L_PAREN':
            depth += 1
        elif kind == 'R_PAREN':
            if depth == 0:
                return index - 1
            depth -= 1
        elif depth == 0 and kind in CONDITION_ENDS:
            return index - 1
    return len(tokens) - 1


def temporal_of(text: str) -> Optional[Dict]:
    """
    A query with temporal joins as the engine runs it; None for a query without one. Each
    joins a history table (a PostgreSQL sink's `history` mode) for the version of the
    message's key valid at its time, or with AS OF PROCTIME() the current version (of any
    table, a history or not, as the engine finds at its first connection):

        SELECT o.order_id, o.amount, p.price, p.name AS product
        FROM messages AS o
        LEFT JOIN products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p
          ON o.product_id = p.id

    The query comes back reading `__mage_join_<n>` for each join, a table the engine makes
    each batch from the history (a row for each message whose key had a version), linked by
    `__mage_row` in place of the key test; `joins` has each table's history, key, match
    column and as_of field. JOIN drops a message without a version, LEFT JOIN keeps it.
    """
    import sqlglot
    from sqlglot import exp

    query = query_of(text)
    if not SYSTEM_TIME.search(query):
        return None
    try:
        tree = sqlglot.parse_one(query, read='snowflake')
    except sqlglot.errors.ParseError as error:
        raise StreamSqlError(f'the query does not parse: {error}') from None
    example = ('SELECT ... FROM messages AS o JOIN products_history FOR SYSTEM_TIME AS OF '
               'o.ordered_at AS p ON o.product_id = p.id')
    versioned = [t for t in tree.find_all(exp.Table) if t.args.get('version') is not None]
    joins = [j for j in (tree.args.get('joins') or []) if j.this.args.get('version')]
    if not isinstance(tree, exp.Select) or len(versioned) != len(joins):
        raise StreamSqlError(f'a temporal join joins the query\'s own messages: {example}')
    source = tree.args.get('from') or tree.args.get('from_')
    if source is None or not isinstance(source.this, exp.Table) or \
            source.this.name != 'messages':
        raise StreamSqlError(f'a query with a temporal join reads messages in FROM: {example}')
    messages = source.this.alias_or_name
    alias = source.this.args.get('alias')
    messages_sql = alias.this.sql() if alias is not None else 'messages'

    found = []
    for join in joins:
        side = (join.args.get('side') or '').upper()
        kind = (join.args.get('kind') or '').upper()
        if (side, kind) not in JOINS_BUILT:
            raise StreamSqlError(
                f'{" ".join(filter(None, [side, kind]))} JOIN ... FOR SYSTEM_TIME is not built: '
                'a temporal join is JOIN (a message whose key had no version then is dropped) '
                'or LEFT JOIN (it goes on with nulls)'
            )
        table = join.this
        if table.args.get('catalog'):
            raise StreamSqlError(f'{table.sql()}: a history table is table or schema.table')
        version = table.args['version']
        if ' '.join((version.args.get('kind') or '').upper().split()) != 'AS OF':
            raise StreamSqlError('FOR SYSTEM_TIME AS OF is built; BETWEEN, FROM ... TO and '
                                 'CONTAINED IN are not')
        at = version.expression
        if isinstance(at, exp.Column) and at.table in ('', messages):
            as_of = at.name
        elif isinstance(at, exp.Anonymous) and at.name.upper() == 'PROCTIME' and \
                not at.expressions:
            as_of = None
        else:
            raise StreamSqlError(
                f'AS OF {at.sql()} is not built: AS OF a field of the messages with their time '
                f'(ISO 8601 text or Unix milliseconds), such as {messages}.ordered_at, or AS OF '
                'PROCTIME() for each key\'s current version'
            )
        joined = table.alias_or_name
        on = join.args.get('on')
        if join.args.get('using') or on is None:
            raise StreamSqlError(
                f'a temporal join names its key in ON: {messages}.product_id = {joined}.id'
            )
        # ON is the key, and tests of the joined table's own columns, joined by AND: those
        # filter its rows before the join (a derived table), as ON does.
        on = on.unnest()
        parts = list(on.flatten(unnest=False)) if isinstance(on, exp.And) else [on]
        keys, tests = [], []
        for part in parts:
            bare = part.unnest()
            sides = [bare.this, bare.expression] if isinstance(bare, exp.EQ) else []
            if len(sides) == 2 and all(isinstance(c, exp.Column) for c in sides) and \
                    {c.table for c in sides} & {joined} and \
                    {c.table for c in sides} - {joined}:
                keys.append(sides)
                continue
            read = {c.table for c in part.find_all(exp.Column)}
            unknown = read - {joined, messages, ''}
            if unknown:
                raise StreamSqlError(
                    f'ON {part.sql()}: {", ".join(sorted(unknown))} is not a table of the '
                    f'query; name the key as {messages}.<field> = {joined}.<column>'
                )
            if not read or read - {joined}:
                raise StreamSqlError(
                    f'ON {part.sql()}: a temporal join\'s ON is its key and tests of '
                    f'{joined}\'s own columns; test the messages\' columns in WHERE'
                )
            tests.append(part)
        if len(keys) != 1:
            raise StreamSqlError(
                f'a temporal join\'s ON has one key, {messages}.product_id = {joined}.id; '
                f'it has {len(keys)}'
            )
        mine, theirs = keys[0] if keys[0][1].table == joined else keys[0][::-1]
        if mine.table not in ('', messages):
            raise StreamSqlError(
                f'ON {mine.sql()} = {theirs.sql()}: name the key as '
                f'{messages}.<field> = {joined}.<column>'
            )
        table_alias = table.args.get('alias')
        found.append(dict(
            history='.'.join(filter(None, [table.db, table.name])),
            key=mine.name,
            match=theirs.name,
            as_of=as_of,
            alias=table_alias is not None,
            joined_sql=(table_alias.this if table_alias is not None else table.this).sql(),
            where=' AND '.join(f'({test.sql()})' for test in tests),
        ))

    # The text rewritten by its tokens, so the rest of the query is the user's as written:
    # `<table> FOR SYSTEM_TIME AS OF <time>` becomes the join's table, and its ON the link.
    tokens = sqlglot.tokenize(query, read='snowflake')
    starts = [
        i for i in range(len(tokens) - 3)
        if tokens[i].token_type.name == 'FOR' and tokens[i + 1].text.upper() == 'SYSTEM_TIME'
        and tokens[i + 2].text.upper() == 'AS' and tokens[i + 3].text.upper() == 'OF'
    ]
    if len(starts) != len(found):
        raise StreamSqlError(f'a temporal join joins the query\'s own messages: {example}')
    edits = []
    for n, (at, join) in enumerate(zip(starts, found)):
        name = f'__mage_join_{n}'
        first = at - 1
        while first >= 2 and tokens[first - 1].token_type.name == 'DOT':
            first -= 2
        last = at + 4
        if last + 1 < len(tokens) and tokens[last + 1].token_type.name == 'DOT':
            last = _name_end(tokens, last)
        elif last + 2 < len(tokens) and tokens[last + 1].token_type.name == 'L_PAREN':
            last += 2
        source = name
        if join['where']:
            source = f'(SELECT * FROM {name} AS {join["joined_sql"]} WHERE {join["where"]})'
        edits.append((tokens[first].start, tokens[last].end,
                      source if join['alias'] else f'{source} AS {join["joined_sql"]}'))
        on = next(i for i in range(last + 1, len(tokens)) if tokens[i].token_type.name == 'ON')
        end = _condition_end(tokens, on + 1)
        edits.append((tokens[on + 1].start, tokens[end].end,
                      f'{messages_sql}.{JOIN_ROW} = {join["joined_sql"]}.{JOIN_ROW}'))
        join['name'] = name
    for start, end, replacement in sorted(edits, reverse=True):
        query = query[:start] + replacement + query[end + 1:]
    return dict(
        query=query,
        joins=[{k: join[k] for k in ('name', 'history', 'key', 'match', 'as_of')}
               for join in found],
    )


# A history table's own columns (connector-postgres history.rs).
VALID_FROM = 'valid_from'
VALID_TO = 'valid_to'
DELETED = '_mage_deleted'
PROGRESS_TABLE = 'mageml_history_progress'
HISTORY_POLL_MOST = 2.0


def _kind_of_type(data_type: str) -> str:
    """A joined column's kind, from its PostgreSQL type as row_to_json writes its values
    (stream_sql.rs kind_of_type)."""
    if data_type in ('smallint', 'integer', 'bigint'):
        return 'int'
    if data_type in ('real', 'double precision', 'numeric'):
        return 'float'
    if data_type == 'boolean':
        return 'bool'
    if data_type in ('json', 'jsonb', 'ARRAY'):
        return 'json'
    return 'text'


def _key_text(value: Any) -> Optional[str]:
    """A value as the text a key or time is matched by (lookup.rs key_text): text as it is,
    numbers and booleans as their JSON text; None for null, objects and arrays."""
    if value is None or isinstance(value, (dict, list)):
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value)


def _time_of(text: str) -> str:
    """A message's time, ISO 8601 text or Unix milliseconds, as a timestamp (lookup.rs)."""
    return (f"(CASE WHEN {text} ~ '^-?[0-9]+(\\.[0-9]+)?$' THEN "
            f"to_timestamp({text}::double precision / 1000) ELSE {text}::timestamptz END)")


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Histories:
    """
    The rows of a SQL block's temporal joins, read with the engine's queries (connector-
    postgres lookup.rs) through the block's io_config.yaml profile (data_provider_profile,
    default `default`). AS OF <field> reads the version of each message's key valid at its
    time, after waiting up to `wait_seconds` for the history to be through the batch's latest
    time (the engine waits 30; `log` hears when it was not); AS OF PROCTIME() reads the
    current version, or a plain table's rows. The connection opens at the first read.
    """

    def __init__(self, repo_path: str, configuration: Optional[Dict],
                 wait_seconds: float = 0, log=None):
        configuration = configuration or {}
        self.repo_path = repo_path
        self.provider = configuration.get('data_provider')
        self.profile = configuration.get('data_provider_profile') or 'default'
        self.wait_seconds = wait_seconds
        self.log = log
        self.schema = 'public'
        self._loader = None
        self._columns: Dict[str, List[Tuple[str, str]]] = {}

    def __enter__(self) -> 'Histories':
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def close(self) -> None:
        if self._loader is not None:
            self._loader.close()
            self._loader = None

    def _open(self):
        if self.provider not in (None, '', 'postgres'):
            raise StreamSqlError('a temporal join reads a PostgreSQL history; the block\'s '
                                 f'data provider is {self.provider}')
        if self._loader is None:
            from mage_ai.io.config import ConfigFileLoader
            from mage_ai.io.postgres import Postgres

            path = os.path.join(self.repo_path, 'io_config.yaml')
            if not os.path.isfile(path):
                raise StreamSqlError('a temporal join reads its history through the block\'s '
                                     f'io_config.yaml profile, and there is no {path}')
            loader = Postgres.with_config(ConfigFileLoader(path, self.profile))
            loader.open()
            loader.conn.autocommit = True
            self._loader = loader
            # As the engine's lookup names a table without a schema: the profile's, or public.
            self.schema = loader.settings.get('schema') or 'public'
        return self._loader

    def _query(self, sql: str, parameters: Tuple) -> List[Tuple]:
        self._open()
        try:
            with self._loader.conn.cursor() as cursor:
                cursor.execute(sql, parameters)
                return cursor.fetchall()
        except Exception:
            # A broken connection is opened again at the next read.
            if self._loader.conn.closed:
                self.close()
            raise

    def _table(self, history: str) -> Tuple[str, str]:
        """The table's schema and name; a name without a schema is in the profile's."""
        self._open()
        schema, _, name = history.rpartition('.')
        return schema or self.schema, name

    def columns(self, history: str) -> List[Tuple[str, str]]:
        """The table's columns and their types (information_schema's data_type), in order,
        asked once: the joined table has them in every batch."""
        if history not in self._columns:
            schema, name = self._table(history)
            found = self._query(
                'SELECT column_name::text, data_type::text FROM information_schema.columns '
                'WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position',
                (schema, name),
            )
            if not found:
                raise StreamSqlError(f'the joined table {history} is not in {schema} '
                                     f'(io_config.yaml profile {self.profile})')
            self._columns[history] = [(column, data_type) for column, data_type in found]
        return self._columns[history]

    def rows(self, join: Dict, messages: List[Dict]) -> List[Optional[Dict]]:
        """Each message's row of a join (temporal_of's), None without a key, a time or a row."""
        is_history = any(name == VALID_TO for name, _ in self.columns(join['history']))
        schema, name = self._table(join['history'])
        table = f'{_quote(schema)}.{_quote(name)}'
        match = _quote(join['match'])
        at: List[int] = []
        keys: List[str] = []
        times: List[str] = []
        for index, message in enumerate(messages):
            key = _key_text(message.get(join['key']))
            moment = _key_text(message.get(join['as_of'])) if join['as_of'] else ''
            if key is not None and moment is not None:
                at.append(index)
                keys.append(key)
                times.append(moment)
        found: List[Optional[Dict]] = [None] * len(messages)
        if not keys:
            return found
        if join['as_of']:
            if not is_history:
                raise StreamSqlError(
                    f'{join["history"]} has no {VALID_TO} column, so it is not a history '
                    'table: AS OF a message\'s time reads a history (a PostgreSQL sink\'s '
                    'history mode); AS OF PROCTIME() reads a table\'s current rows'
                )
            self._wait(schema, f'{schema}.{name}', times)
            moment = _time_of('k.at')
            rows = self._query(
                f'SELECT k.n, row_to_json(h)::text FROM unnest(%s::text[], %s::text[]) '
                f'WITH ORDINALITY AS k(key, at, n) JOIN {table} AS h ON h.{match}::text = k.key '
                f'AND h.{VALID_FROM} <= {moment} AND (h.{VALID_TO} IS NULL OR {moment} < '
                f'h.{VALID_TO}) AND NOT h.{_quote(DELETED)}',
                (keys, times),
            )
            for n, text in rows:
                if found[at[n - 1]] is None:
                    found[at[n - 1]] = json.loads(text)
            return found
        current = f' AND h.{VALID_TO} IS NULL AND NOT h.{_quote(DELETED)}' if is_history else ''
        by_key: Dict[str, Dict] = {}
        for (text,) in self._query(
            f'SELECT row_to_json(h)::text FROM {table} AS h WHERE h.{match}::text = ANY(%s)'
            f'{current}',
            (keys,),
        ):
            row = json.loads(text)
            by_key.setdefault(_key_text(row.get(join['match'])), row)
        for index, key in zip(at, keys):
            found[index] = by_key.get(key)
        return found

    def _wait(self, schema: str, label: str, times: List[str]) -> None:
        """Waits up to wait_seconds for the history to be through the latest of `times`
        (mageml_history_progress), as the engine does before it joins a batch."""
        if self.wait_seconds <= 0:
            return
        deadline = time.monotonic() + self.wait_seconds
        pause = 0.1
        while True:
            try:
                covered = self._query(
                    f'SELECT coalesce((SELECT through FROM {_quote(schema)}.'
                    f'{_quote(PROGRESS_TABLE)} WHERE history_table = %s) >= (SELECT '
                    f'max({_time_of("k.at")}) FROM unnest(%s::text[]) AS k(at)), false)',
                    (label, times),
                )[0][0]
            except Exception as error:
                # No progress table yet: the history has nothing.
                if getattr(error, 'pgcode', None) != '42P01':
                    raise
                covered = False
            now = time.monotonic()
            if covered:
                return
            if now >= deadline:
                if self.log is not None:
                    self.log(f'the history {label} is not through this batch\'s latest time '
                             f'after {self.wait_seconds} s; the batch joins the versions it has')
                return
            time.sleep(min(pause, deadline - now))
            pause = min(pause * 2, HISTORY_POLL_MOST)
