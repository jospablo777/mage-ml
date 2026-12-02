"""
Temporal joins: the query rewritten to read a table per join, and Histories, which reads
those tables from PostgreSQL with the engine's queries.
"""
import json
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

from .base import StreamSqlError, query_of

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
