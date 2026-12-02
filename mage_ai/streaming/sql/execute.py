"""
Running a SQL block's query on a batch in the editor, as the engine runs it.
"""
from typing import Dict, List, Optional

from .base import StreamSqlError, _frame, _value, columns_of, query_of
from .joins import JOIN_ROW, Histories, _kind_of_type, temporal_of
from .patterns import pattern_of
from .windows import window_of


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
