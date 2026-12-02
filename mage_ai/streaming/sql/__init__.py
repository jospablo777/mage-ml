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

The package, lowest layer first (a module imports only from the ones above it
in this list):

    base           What the rest shares
    windows        A query that groups by a window of event time (TUMBLE, HOP, SESSION) as
                   the engine's window block
    patterns       A MATCH_RECOGNIZE query as the engine's pattern block
    joins          Temporal joins
    execute        Running a SQL block's query on a batch in the editor, as the engine runs
                   it
"""
from .base import (  # noqa: F401
    REFERENCE,
    SUBQUERY_COMPARISON,
    TYPES,
    StreamSqlError,
    columns_of,
    query_of,
)
from .execute import (  # noqa: F401
    run,
)
from .joins import (  # noqa: F401
    CONDITION_ENDS,
    DELETED,
    HISTORY_POLL_MOST,
    JOIN_ROW,
    JOINS_BUILT,
    NAME_TOKENS,
    PROGRESS_TABLE,
    SYSTEM_TIME,
    VALID_FROM,
    VALID_TO,
    Histories,
    temporal_of,
)
from .patterns import (  # noqa: F401
    COMPARISONS,
    FLIPPED,
    MATCH_RECOGNIZE,
    MEASURE_FUNCTIONS,
    PATTERN_TERM,
    WITHIN,
    pattern_of,
)
from .windows import (  # noqa: F401
    AGGREGATES,
    SESSION_CALL,
    UNITS,
    WINDOW_CALL,
    WINDOWS,
    window_of,
)
