"""
A MATCH_RECOGNIZE query as the engine's pattern block: steps, quantifiers, conditions and
measures.
"""
import re
from typing import Dict, Optional

from .base import StreamSqlError, query_of
from .windows import _field, _seconds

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
