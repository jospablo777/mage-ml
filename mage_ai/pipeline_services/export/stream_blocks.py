"""
Stream blocks the engine runs itself: SQL (windows, patterns, temporal joins), lookups,
windows and patterns.
"""
import re
from pathlib import Path
from typing import Dict, List, Optional

from .base import Capture, _digest, _json_safe, _literal
from .connectors import compile_stream_config
from .settings import compile_io_config

WINDOW_TYPES = ('tumbling', 'hopping', 'session')
WINDOW_FUNCTIONS = ('sum', 'min', 'max', 'avg', 'distinct')


STREAM_SQL_REFERENCE = re.compile(r'\{\{(.*?)\}\}', re.S)


def _window_entry_of(block, path: Path, project: Path, capture_: Capture, spec: Dict) -> Dict:
    """The manifest entry of a window block, written in SQL or YAML."""
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='window',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        window=spec,
    )


def _stream_sql_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                      problems: List[str]) -> Optional[Dict]:
    """
    A stream's SQL transformer, which the engine runs on each batch with Polars SQL: the
    batch is the table `messages` (Mage's `{{ df_1 }}` too), the stream's broadcast values
    the table `broadcast` (stream_sql.rs).
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        text = path.read_text(encoding='utf-8')
    except OSError as error:
        problems.append(f'{where}: {error}')
        return None
    others = sorted({
        reference.strip() for reference in STREAM_SQL_REFERENCE.findall(text)
        if reference.strip() != 'df_1'
    })
    if others:
        problems.append(
            f'{where} uses {", ".join("{{ " + o + " }}" for o in others)}; a stream\'s SQL '
            'block reads the table messages (also {{ df_1 }}) and broadcast.'
        )
        return None
    from mage_ai.streaming import sql as stream_sql

    try:
        stream_sql.query_of(text)
        window = stream_sql.window_of(text)
        pattern = stream_sql.pattern_of(text)
        temporal = stream_sql.temporal_of(text) if window is None and pattern is None else None
    except stream_sql.StreamSqlError as error:
        problems.append(f'{where}: {error}.')
        return None
    if len(block.upstream_block_uuids or []) > 1:
        problems.append(f'{where} reads {len(block.upstream_block_uuids)} blocks; a stream '
                        'block reads one.')
        return None
    if window is not None:
        # Grouped by a window: the engine's window block, which keeps its windows.
        spec = _window_spec(window, where, problems)
        if spec is None:
            return None
        return _window_entry_of(block, path, project, capture_, spec)
    if pattern is not None:
        # MATCH_RECOGNIZE: the engine's pattern block. The column it orders by is checked
        # against the stream's event time once that is read (_stream_entry).
        spec = _pattern_spec(pattern['pattern'], where, problems)
        if spec is None:
            return None
        capture_.files.add(path)
        return dict(
            uuid=block.uuid,
            type='transformer',
            language='pattern',
            file=str(path.relative_to(project)),
            sha256=_digest(path),
            upstream=list(block.upstream_block_uuids or []),
            pattern=spec,
            order_by=pattern['order_by'],
        )
    try:
        columns = stream_sql.columns_of(block.configuration)
    except stream_sql.StreamSqlError as error:
        problems.append(f'{where}: {error}.')
        return None
    capture_.files.add(path)
    capture_.has_stream_sql = True
    entry = dict(
        uuid=block.uuid,
        type='transformer',
        language='sql',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
    )
    if columns:
        # The engine reads the declared columns from the block's configuration.
        entry['configuration'] = dict(columns=_json_safe(block.configuration['columns']))
    if temporal is not None:
        # Temporal joins: the engine runs the compiled query, each joined table made per batch
        # by a history lookup through the block's io_config.yaml profile.
        connection = _join_connection(block, capture_, where, problems)
        if connection is None:
            return None
        entry['joins'] = dict(query=temporal['query'], tables=[
            dict(name=join['name'], lookup=dict(
                connection=connection,
                history=join['history'],
                key=join['key'],
                match=join['match'],
                **({'as_of': join['as_of']} if join['as_of'] else {}),
            ))
            for join in temporal['joins']
        ])
    return entry


# io_config.yaml's PostgreSQL settings as a lookup's connection.
JOIN_CONNECTION = dict(
    host='POSTGRES_HOST', port='POSTGRES_PORT', database='POSTGRES_DBNAME',
    username='POSTGRES_USER', password='POSTGRES_PASSWORD', schema='POSTGRES_SCHEMA',
    sslmode='POSTGRES_SSLMODE', sslrootcert='POSTGRES_SSLROOTCERT',
    connect_timeout='POSTGRES_CONNECT_TIMEOUT',
)


def _join_connection(block, capture_: Capture, where: str,
                     problems: List[str]) -> Optional[Dict]:
    """
    The PostgreSQL connection a SQL block's temporal joins read their histories through:
    the block's io_config.yaml profile (data_provider_profile, default `default`), its
    env_var() references kept for the service to fill in.
    """
    configuration = block.configuration or {}
    provider = configuration.get('data_provider')
    if provider not in (None, '', 'postgres'):
        problems.append(f'{where}: a temporal join reads a PostgreSQL history; the block\'s '
                        f'data provider is {provider}.')
        return None
    profile = configuration.get('data_provider_profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        settings = (
            compile_io_config(path.read_text(encoding='utf-8'), profile) if path.is_file() else None
        )
    except ValueError as error:
        problems.append(f'{where}: {error}')
        return None
    if settings is None:
        problems.append(f'{where}: a temporal join reads its history through the block\'s '
                        f'io_config.yaml profile, and there is no profile {profile}.')
        return None
    found = len(problems)
    method = str(settings.get('POSTGRES_CONNECTION_METHOD') or 'direct').lower()
    if method != 'direct':
        problems.append(f'{where}: profile {profile} connects by {method}; services connect '
                        'to PostgreSQL directly.')
    for key in ('POSTGRES_HOST', 'POSTGRES_DBNAME', 'POSTGRES_USER'):
        if not settings.get(key):
            problems.append(f'{where}: profile {profile} has no {key}, which a temporal '
                            'join needs.')
    if _literal(settings.get('POSTGRES_PASSWORD')):
        problems.append(
            f"{where}: profile {profile} writes POSTGRES_PASSWORD in io_config.yaml; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if len(problems) > found:
        return None
    return {name: settings[key] for name, key in JOIN_CONNECTION.items()
            if settings.get(key) not in (None, '')}


def _is_lookup(pipeline, block) -> bool:
    try:
        config = compile_stream_config(Path(block.file_path).read_text(encoding='utf-8'),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return False
    return isinstance(config, dict) and 'lookup' in config


LOOKUP_SETTINGS = {
    'connection', 'query', 'key', 'match', 'into', 'cache_seconds', 'cache_rows', 'missing',
    'history', 'as_of', 'max_wait_seconds',
}
LOOKUP_CONNECTION_SETTINGS = {
    'host', 'port', 'database', 'username', 'user', 'password', 'sslmode', 'sslrootcert',
    'connect_timeout', 'schema',
}
LOOKUP_MISSING = ('keep', 'drop', 'dead_letter')


def _lookup_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                  problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `lookup:`, which the engine runs (service/src/stream_lookup.rs):
    each message gets the row of a PostgreSQL query that matches its key, asked once per
    batch for the keys its cache does not hold.

        lookup:
          connection:
            host: "{{ env_var('PG_HOST') }}"
            database: shop
            username: reader
            password: "{{ env_var('PG_PASSWORD') }}"
          query: SELECT id, name, category FROM products WHERE id::text = ANY($1)
          key: product_id
          match: id
          into: product            # optional: without it the row's columns merge
          cache_seconds: 300
          missing: keep            # keep, drop or dead_letter

    A temporal join reads a history table (a PostgreSQL sink's `history` mode) instead of a
    query: `history: products_history` and `as_of: ordered_at` give each message the version
    valid at its time, after waiting up to `max_wait_seconds` for the history to reach it.
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(
            path.read_text(encoding='utf-8'), getattr(pipeline, 'variables', None)
        )
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    lookup = config.get('lookup')
    if not isinstance(lookup, dict):
        problems.append(f'{where}: lookup is a mapping of its connection, query and key.')
        return None
    found = len(problems)
    unknown = sorted(set(lookup) - LOOKUP_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown lookup settings {", ".join(unknown)}.')
    connection = lookup.get('connection')
    if not isinstance(connection, dict):
        problems.append(f'{where}: lookup needs connection, the PostgreSQL host, database, '
                        'username and password.')
        connection = {}
    unknown = sorted(set(connection) - LOOKUP_CONNECTION_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown lookup connection settings {", ".join(unknown)}.')
    for key in ('host', 'database'):
        if not connection.get(key):
            problems.append(f'{where}: the lookup connection needs {key}.')
    if not (connection.get('username') or connection.get('user')):
        problems.append(f'{where}: the lookup connection needs username.')
    if _literal(connection.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    query = lookup.get('query')
    history = lookup.get('history')
    if history is not None:
        if not isinstance(history, str) or not history:
            problems.append(f'{where}: lookup history is a history table, such as '
                            'products_history.')
        if query:
            problems.append(f'{where}: lookup reads a query or a history table, not both.')
    elif not isinstance(query, str) or '$1' not in query:
        problems.append(f'{where}: the lookup query reads the keys as $1, a text array, such as '
                        'SELECT id, name FROM products WHERE id::text = ANY($1).')
    as_of = lookup.get('as_of')
    if as_of is not None:
        if not isinstance(as_of, str) or not as_of:
            problems.append(f'{where}: lookup as_of is the message field with its time.')
        if history is None:
            problems.append(f'{where}: lookup as_of reads a history table: set history.')
    wait = lookup.get('max_wait_seconds', 30)
    if isinstance(wait, bool) or not isinstance(wait, (int, float)) or wait < 0:
        problems.append(f'{where}: lookup max_wait_seconds is a number of seconds, 0 or more.')
    for key in ('key', 'match'):
        if not isinstance(lookup.get(key), str) or not lookup.get(key):
            problems.append(f'{where}: lookup needs {key}: the '
                            + ('message field whose value is looked up.' if key == 'key'
                               else 'column of the query\'s rows that holds the key.'))
    if lookup.get('into') is not None and not isinstance(lookup.get('into'), str):
        problems.append(f'{where}: lookup into is the field the row goes into.')
    seconds = lookup.get('cache_seconds', 300)
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or seconds < 0:
        problems.append(f'{where}: lookup cache_seconds is a number of seconds, 0 or more.')
    rows = lookup.get('cache_rows', 100000)
    if isinstance(rows, bool) or not isinstance(rows, int) or rows < 1:
        problems.append(f'{where}: lookup cache_rows is a number of keys, 1 or more.')
    missing = lookup.get('missing', 'keep')
    if missing not in LOOKUP_MISSING:
        problems.append(f'{where}: lookup missing is one of {", ".join(LOOKUP_MISSING)}.')
    if len(problems) > found:
        return None
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='lookup',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        lookup={k: v for k, v in lookup.items() if k in LOOKUP_SETTINGS},
    )


def _window_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                  problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `window:`, which the engine computes over event time:

        window:
          key: card_id                  # optional: windows per value of this field
          type: tumbling                # tumbling, hopping or session
          size_seconds: 60              # tumbling and hopping
          slide_seconds: 10             # hopping: a new window every slide
          gap_seconds: 300              # session: a key's events closer than this
          aggregate:
            payments: count
            total: {sum: amount}
            largest: {max: amount}
            mean: {avg: amount}
            shops: {distinct: shop_id}
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(
            path.read_text(encoding='utf-8'), getattr(pipeline, 'variables', None)
        )
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    window = config.get('window')
    if not isinstance(window, dict):
        problems.append(f'{where} is a YAML transformer without window:; YAML transformers in '
                        'a stream are windows, lookups or patterns, and the others are written '
                        'in Python, Rust or R.')
        return None
    spec = _window_spec(window, where, problems)
    if spec is None:
        return None
    return _window_entry_of(block, path, project, capture_, spec)


def _window_spec(window: Dict, where: str, problems: List[str]) -> Optional[Dict]:
    """The engine's window spec of a YAML window: or of a SQL query grouped by a window
    (streaming/sql/windows.py window_of); None with the problems said."""
    kind = window.get('type', 'tumbling')
    if kind not in WINDOW_TYPES:
        problems.append(f'{where}: window type is one of {", ".join(WINDOW_TYPES)}.')
        return None

    def millis(name: str) -> Optional[int]:
        value = window.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            problems.append(f'{where}: window {name} is a number of seconds above 0.')
            return None
        return int(value * 1000)

    if kind == 'tumbling':
        spec_kind = dict(type=kind, size_ms=millis('size_seconds'))
    elif kind == 'hopping':
        spec_kind = dict(type=kind, size_ms=millis('size_seconds'),
                         slide_ms=millis('slide_seconds'))
        if (None not in spec_kind.values()
                and spec_kind['size_ms'] % spec_kind['slide_ms'] != 0):
            problems.append(f'{where}: a hopping window\'s size is a whole number of slides.')
    else:
        spec_kind = dict(type=kind, gap_ms=millis('gap_seconds'))
    key_as = window.get('key_as')
    if key_as is not None and (not isinstance(key_as, str) or not key_as
                               or key_as in ('window_start', 'window_end')):
        problems.append(f'{where}: key_as names the result\'s field for the key, other than '
                        'window_start and window_end.')
        return None
    aggregates = []
    for name, function in (window.get('aggregate') or {}).items():
        if name in (key_as or 'key', 'window_start', 'window_end'):
            problems.append(f'{where}: {name} is a field of every window result; name the '
                            'aggregate otherwise.')
        elif function == 'count':
            aggregates.append([str(name), 'count'])
        elif (isinstance(function, dict) and len(function) == 1
              and next(iter(function)) in WINDOW_FUNCTIONS
              and isinstance(next(iter(function.values())), str)):
            ((fn, field),) = function.items()
            aggregates.append([str(name), {fn: field}])
        else:
            problems.append(f'{where}: aggregate {name} is count, or one of '
                            f'{", ".join(WINDOW_FUNCTIONS)} of a field, such as '
                            '{sum: amount}.')
    if not aggregates:
        problems.append(f'{where}: a window needs aggregate, such as {{payments: count}}.')
    if None in spec_kind.values() or not aggregates:
        return None
    spec = dict(key=window.get('key'), kind=spec_kind, aggregates=aggregates)
    if key_as:
        spec['key_as'] = key_as
    return spec


def _is_pattern(pipeline, block) -> bool:
    try:
        config = compile_stream_config(Path(block.file_path).read_text(encoding='utf-8'),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return False
    return isinstance(config, dict) and 'pattern' in config


PATTERN_SETTINGS = {'key', 'key_as', 'within_seconds', 'steps', 'without', 'measures'}
PATTERN_MEASURES = ('first', 'last', 'sum', 'min', 'max', 'avg', 'count')
PATTERN_STEP_SETTINGS = {'name', 'where', 'times', 'more', 'at_most', 'absent', 'without'}
PATTERN_OPS = ('eq', 'ne', 'lt', 'le', 'gt', 'ge', 'in', 'exists')
PATTERN_FIELDS = ('pattern_start', 'pattern_end')


def _pattern_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                   problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `pattern:`, which the engine matches over event time
    (mage_stream_core::pattern): per key, steps that happen in order within a limit.

        pattern:
          key: card_id                  # optional: matches per value of this field
          within_seconds: 600           # from the first step's event to the last step
          steps:
            - name: small
              where: {amount: {lt: 1}}
            - name: large
              where: {amount: {gt: 500}, currency: EUR}
          without: {type: card_reset}   # optional: drops the key's matches in progress
          measures:                     # optional: the result's fields in place of the
            small_amount: {first: small.amount}   # steps' events
            large_amount: {last: large.amount}
            matched_at: pattern_end

    A step's `where` tests fields (`a.b` for a nested one): a value is equality, a mapping
    takes eq, ne, lt, le, gt, ge, in (a list) or exists (true or false). `times: 3` takes
    three events, and with `more: true` three or more (every further event that meets it,
    until the next step's); `times: 0` makes a step optional: at most one event, or any
    number with `more`; `at_most: 5` bounds a step's events; `absent: true` on the last
    step is met when no event meets it within the limit. A measure is pattern_start,
    pattern_end, or first, last, sum, min, max, avg or count of `step.field` (count of
    `step` counts its events). A SQL block's MATCH_RECOGNIZE query compiles to these
    settings (streaming/sql/patterns.py pattern_of).
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(
            path.read_text(encoding='utf-8'), getattr(pipeline, 'variables', None)
        )
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    spec = _pattern_spec(config.get('pattern'), where, problems)
    if spec is None:
        return None
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='pattern',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        pattern=spec,
    )


def _pattern_condition(tests, where: str, problems: List[str]) -> Optional[List[Dict]]:
    """A `where:` mapping as the engine's tests; None with the problems said."""
    if tests is None:
        return []
    if not isinstance(tests, dict):
        problems.append(f'{where} is a mapping of fields to values or tests, such as '
                        '{amount: {gt: 500}}.')
        return None
    found = []
    for name, test in tests.items():
        if not isinstance(test, dict):
            found.append(dict(field=str(name), op='eq', value=test))
            continue
        for op, value in test.items():
            if op not in PATTERN_OPS:
                problems.append(f'{where}: {name} takes {", ".join(PATTERN_OPS)}, not {op}.')
                return None
            if op == 'in' and not isinstance(value, list):
                problems.append(f'{where}: in on {name} takes a list of values.')
                return None
            if op == 'exists' and not isinstance(value, bool):
                problems.append(f'{where}: exists on {name} is true or false.')
                return None
            if op in ('lt', 'le', 'gt', 'ge') and (
                    isinstance(value, bool) or not isinstance(value, (int, float, str))):
                problems.append(f'{where}: {op} on {name} takes a number or a text.')
                return None
            found.append(dict(field=str(name), op=op, value=value))
    return found


def _pattern_spec(pattern, where: str, problems: List[str]) -> Optional[Dict]:
    """The engine's pattern spec of a YAML pattern; None with the problems said."""
    if not isinstance(pattern, dict):
        problems.append(f'{where}: pattern is a mapping with steps and within_seconds.')
        return None
    extra = sorted(set(pattern) - PATTERN_SETTINGS)
    if extra:
        problems.append(f'{where}: pattern takes {", ".join(sorted(PATTERN_SETTINGS))}, not '
                        f'{", ".join(extra)}.')
        return None
    within = pattern.get('within_seconds')
    if isinstance(within, bool) or not isinstance(within, (int, float)) or within <= 0:
        problems.append(f'{where}: pattern within_seconds is a number of seconds above 0.')
        return None
    key_as = pattern.get('key_as')
    if key_as is not None and (not isinstance(key_as, str) or not key_as
                               or key_as in PATTERN_FIELDS):
        problems.append(f'{where}: key_as names the result\'s field for the key, other than '
                        'pattern_start and pattern_end.')
        return None
    reserved = {key_as or 'key', *PATTERN_FIELDS}
    raw_steps = pattern.get('steps')
    if not isinstance(raw_steps, list) or not raw_steps:
        problems.append(f'{where}: pattern steps is a list, such as [{{name: small, where: '
                        '{amount: {lt: 1}}}, {name: large, where: {amount: {gt: 500}}}].')
        return None
    steps, names = [], set()
    for index, step in enumerate(raw_steps, start=1):
        if not isinstance(step, dict) or not isinstance(step.get('name'), str) or \
                not step['name']:
            problems.append(f'{where}: pattern step {index} is a mapping with a name.')
            return None
        name = step['name']
        extra = sorted(set(step) - PATTERN_STEP_SETTINGS)
        if extra:
            problems.append(f'{where}: step {name} takes '
                            f'{", ".join(sorted(PATTERN_STEP_SETTINGS))}, not '
                            f'{", ".join(extra)}.')
            return None
        if name in names:
            problems.append(f'{where}: two steps are named {name}.')
            return None
        if name in reserved:
            problems.append(f'{where}: {name} is a field of every pattern result; name the '
                            'step otherwise.')
            return None
        names.add(name)
        times = step.get('times', 1)
        if isinstance(times, bool) or not isinstance(times, int) or times < 0:
            problems.append(f'{where}: step {name} times is a whole number, 0 for an optional '
                            'step.')
            return None
        absent = step.get('absent', False)
        if not isinstance(absent, bool):
            problems.append(f'{where}: step {name} absent is true or false.')
            return None
        if absent and index != len(raw_steps):
            problems.append(f'{where}: step {name} is absent; only the last step can be.')
            return None
        if absent and (index == 1 or times != 1):
            problems.append(f'{where}: absent step {name} follows another step and takes no '
                            'times.')
            return None
        more = step.get('more', False)
        if not isinstance(more, bool):
            problems.append(f'{where}: step {name} more is true or false.')
            return None
        at_most = step.get('at_most')
        if at_most is not None and (isinstance(at_most, bool) or not isinstance(at_most, int)
                                    or at_most < max(times, 1) or more or absent):
            problems.append(f'{where}: step {name} at_most is a whole number, at least times '
                            'and above 0, and not with more.')
            return None
        varies = more or times == 0 or (at_most is not None and at_most > times)
        if varies and (absent or index == len(raw_steps)):
            problems.append(
                f'{where}: step {name} is the last: an optional step or one that takes more '
                'would never end a match; follow it with a step, or end with an absent one.'
            )
            return None
        tests = _pattern_condition(step.get('where'), f'{where}: step {name} where', problems)
        if tests is None:
            return None
        entry = dict(name=name, when=tests, times=times, absent=absent)
        if more:
            entry['more'] = True
        if at_most is not None:
            entry['at_most'] = at_most
        if step.get('without') is not None:
            if index == len(raw_steps):
                problems.append(f'{where}: step {name} is the last: its without has no step '
                                'after it.')
                return None
            without = _pattern_condition(step['without'], f'{where}: step {name} without',
                                         problems)
            if without is None:
                return None
            entry['without'] = without
        steps.append(entry)
    spec = dict(key=pattern.get('key'), within_ms=int(within * 1000), steps=steps)
    if key_as:
        spec['key_as'] = key_as
    if pattern.get('measures') is not None:
        measures = _pattern_measures(pattern['measures'], steps, key_as or 'key', where,
                                     problems)
        if measures is None:
            return None
        spec['measures'] = measures
    if pattern.get('without') is not None:
        without = _pattern_condition(pattern['without'], f'{where}: pattern without', problems)
        if without is None:
            return None
        spec['without'] = without
    return spec


def _pattern_measures(measures, steps: List[Dict], key_field: str, where: str,
                      problems: List[str]) -> Optional[List[Dict]]:
    """A pattern's `measures:` as the engine's measures; None with the problems said."""
    if not isinstance(measures, dict) or not measures:
        problems.append(f'{where}: pattern measures maps each result field to what it takes, '
                        'such as {large_amount: {last: large.amount}}.')
        return None
    by_name = {step['name']: step for step in steps}
    found = []
    for name, value in measures.items():
        name = str(name)
        if name == key_field:
            problems.append(f'{where}: measure {name} is the key\'s field; name it otherwise.')
            return None
        if value in PATTERN_FIELDS:
            found.append(dict(name=name, how='start' if value == 'pattern_start' else 'end'))
            continue
        how, of = next(iter(value.items())) if isinstance(value, dict) and len(value) == 1 \
            else (None, None)
        if how not in PATTERN_MEASURES or not isinstance(of, str) or not of:
            problems.append(
                f'{where}: measure {name} is pattern_start, pattern_end, or one of '
                f'{", ".join(PATTERN_MEASURES)} of step.field, such as {{sum: small.amount}}.')
            return None
        step, _, field = of.partition('.')
        if step not in by_name:
            problems.append(f'{where}: measure {name} reads {of}, and {step} is not a step '
                            f'({", ".join(by_name)}).')
            return None
        if by_name[step]['absent']:
            problems.append(f'{where}: measure {name} reads step {step}, which is absent: it '
                            'has no event.')
            return None
        if not field and how != 'count':
            problems.append(f'{where}: measure {name} names a field of {step}, such as '
                            f'{{{how}: {step}.amount}}.')
            return None
        entry = dict(name=name, how=how, step=step)
        if field:
            entry['field'] = field
        found.append(entry)
    return found
