"""
Runs a streaming pipeline's Spark plan (spark_stream.py, ADR-0047) on a Spark Connect server
and watches it: the process `mage spark-stream` runs, and the container a Spark stream
export runs. It needs pyspark-client and pyarrow, nothing of MageML:

    python spark_runner.py            # plan.json and worker.py beside it

with MAGE_SPARK_REMOTE (sc://host:15002) and MAGE_SPARK_CHECKPOINT set, and the variables
the plan's settings read. With MAGE_SPARK_HEALTH_PORT, GET /healthz on that port answers 200
while the query runs and 503 otherwise, for deploy targets' health checks. It starts the
query, writes its progress every MAGE_SPARK_PROGRESS_SECONDS (10), and on SIGTERM or SIGINT
stops it; the next start continues from the checkpoint. A query that fails ends the process
with 1 and the reason. Spark stops an older run of the same checkpoint when a new one
starts, so a restarted runner never leaves two.

The plan's settings keep their variable references (`{"$parts": [...]}`); they are filled
in from the environment at start, so an export holds no secret.
"""
import json
import os
import re
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional

HERE = Path(__file__).parent
# The target of a dead letter in the blocks' output; a sink's is the block it follows.
DEAD_LETTER = '__dead_letter__'
OUTPUT_SCHEMA = ('target string, key binary, value binary, '
                 'headers array<struct<key: string, value: binary>>')
LOGIN_MODULES = {
    'PLAIN': 'org.apache.kafka.common.security.plain.PlainLoginModule',
    'SCRAM-SHA-256': 'org.apache.kafka.common.security.scram.ScramLoginModule',
    'SCRAM-SHA-512': 'org.apache.kafka.common.security.scram.ScramLoginModule',
}


class SparkRunError(Exception):
    pass


# MageML's shared flag reader (shared/flags.py), copied: this file runs on its own, with no
# MageML installed, so it imports nothing of MageML. A test feeds both the same values and
# requires the same results (test_spark_stream.py RunnerFlagTest).
_TRUE_TEXTS = frozenset({'true', 'yes', 'on', '1'})
_FALSE_TEXTS = frozenset({'false', 'no', 'off', '0'})


def flag(value: Any, default: bool, what: str) -> bool:
    """A true/false setting: a quoted "false" is false (L-245); anything that is neither
    true nor false raises ValueError naming the setting."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return value == 1
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _TRUE_TEXTS:
            return True
        if text in _FALSE_TEXTS:
            return False
    raise ValueError(f'{what} must be true or false, not {value!r}.')


def resolve(value: Any, environ: Mapping[str, str], where: str) -> Any:
    """A setting with its `{"$parts": ...}` references filled in from environ."""
    if isinstance(value, dict) and '$parts' in value:
        text = ''
        for part in value['$parts']:
            if not isinstance(part, dict):
                text += str(part)
                continue
            name = part.get('env')
            if name in environ:
                text += environ[name]
            elif 'default' in part:
                text += str(part['default'] or '')
            else:
                raise SparkRunError(f'{where} reads the environment variable {name}, which is '
                                    'not set.')
        return text
    if isinstance(value, dict):
        return {k: resolve(v, environ, where) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve(v, environ, where) for v in value]
    return value


def kafka_security(config: Dict[str, Any], where: str) -> Dict[str, str]:
    """security_protocol and sasl_config as Spark's kafka.* options."""
    options = {}
    if config.get('security_protocol'):
        options['kafka.security.protocol'] = str(config['security_protocol'])
    sasl = config.get('sasl_config') or {}
    if sasl:
        mechanism = str(sasl.get('mechanism') or 'PLAIN').upper()
        if mechanism not in LOGIN_MODULES:
            raise SparkRunError(f'{where}: SASL {mechanism} has no Spark equivalent yet; use '
                                f"{', '.join(LOGIN_MODULES)}.")

        def quoted(value: Any) -> str:
            return '"' + str(value or '').replace('\\', '\\\\').replace('"', '\\"') + '"'

        options['kafka.sasl.mechanism'] = mechanism
        options['kafka.sasl.jaas.config'] = (
            f'{LOGIN_MODULES[mechanism]} required username={quoted(sasl.get("username"))} '
            f'password={quoted(sasl.get("password"))};'
        )
    return options


def source_options(plan: Dict[str, Any], environ: Mapping[str, str]) -> Dict[str, str]:
    """Spark's Kafka reader options for the plan's source."""
    config = resolve(plan['source']['config'], environ, 'The source')
    batch = plan['source'].get('batch') or {}
    topics = config.get('topics') or config.get('topic')
    if isinstance(topics, list):
        topics = ','.join(str(t) for t in topics)
    if not topics or not config.get('bootstrap_server'):
        raise SparkRunError('The Kafka source needs bootstrap_server and topic.')
    options = {
        'kafka.bootstrap.servers': str(config['bootstrap_server']),
        'subscribe': str(topics),
        'startingOffsets': 'earliest' if config.get('auto_offset_reset') == 'earliest'
        else 'latest',
        # A topic deleted or truncated under the query stops it, as on the engine.
        'failOnDataLoss': 'true',
    }
    if batch.get('max_records'):
        options['maxOffsetsPerTrigger'] = str(int(batch['max_records']))
    options.update(kafka_security(config, 'The source'))
    return options


def sink_options(sink: Dict[str, Any], environ: Mapping[str, str]) -> Dict[str, str]:
    """Spark's Kafka writer options for one of the plan's sinks."""
    where = f"Sink {sink['name']}"
    config = resolve(sink['config'], environ, where)
    if not config.get('bootstrap_server') or not config.get('topic'):
        raise SparkRunError(f'{where} needs bootstrap_server and topic.')
    return {'kafka.bootstrap.servers': str(config['bootstrap_server']),
            'topic': str(config['topic']), **kafka_security(config, where)}


ROCKSDB_STATE_STORE = \
    'org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider'
TABLE_KINDS = ('iceberg', 'delta')
# The engine's column types as Spark SQL's, per table format (Iceberg's timestamp has no time
# zone; Delta's has one).
SQL_TYPES = {
    'long': 'BIGINT', 'bigint': 'BIGINT', 'integer': 'BIGINT', 'int': 'INT',
    'short': 'SMALLINT', 'smallint': 'SMALLINT', 'double': 'DOUBLE', 'float': 'FLOAT',
    'string': 'STRING', 'text': 'STRING', 'varchar': 'STRING', 'boolean': 'BOOLEAN',
    'bool': 'BOOLEAN', 'date': 'DATE', 'binary': 'BINARY', 'timestamptz': 'TIMESTAMP',
}
ICEBERG_ONLY = {'timestamp': 'TIMESTAMP_NTZ'}
DELTA_ONLY = {'timestamp': 'TIMESTAMP'}
NOT_IN_ICEBERG = {'short', 'smallint', 'binary'}
DECIMAL = re.compile(r'^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$')
# day(ts), bucket(16, id), or a column.
PARTITION = re.compile(
    r'^\s*(?:(?P<fn>year|month|day|hour|identity)\((?P<col>[^(),\s]+)\)'
    r'|(?P<nfn>bucket|truncate)\(\s*(?P<n>\d+)\s*,\s*(?P<ncol>[^(),\s]+)\s*\)'
    r'|(?P<plain>[^(),\s]+))\s*$'
)


def quoted_name(name: str) -> str:
    return '`' + str(name).replace('`', '``') + '`'


def sql_type(kind: str, column: str, text: str, where: str) -> str:
    """A declared column type as Spark SQL's, for an Iceberg or Delta table."""
    lower = str(text).strip().lower()
    special = ICEBERG_ONLY if kind == 'iceberg' else DELTA_ONLY
    if lower in special:
        return special[lower]
    if lower in SQL_TYPES and not (kind == 'iceberg' and lower in NOT_IN_ICEBERG):
        return SQL_TYPES[lower]
    decimal = DECIMAL.match(lower)
    if decimal:
        return f'DECIMAL({decimal[1]}, {decimal[2]})'
    raise SparkRunError(f'{where}: column {column}: {text} is not a type the table takes.')


def partition_items(value: Any) -> List[str]:
    """partition_by as a list, with a call YAML split at its comma ([bucket(16, id)]) joined."""
    items = [value] if isinstance(value, str) else list(value or [])
    joined: List[str] = []
    for item in items:
        item = str(item).strip()
        if joined and '(' in joined[-1] and ')' not in joined[-1]:
            joined[-1] = f'{joined[-1]}, {item}'
        else:
            joined.append(item)
    return joined


def partition_sql(kind: str, text: str, where: str) -> (str, str):
    """(the PARTITIONED BY term, the column it reads) of a partition_by item."""
    found = PARTITION.match(text)
    if not found:
        raise SparkRunError(f'{where}: partition_by {text} is not a column or a transform.')
    if found['plain'] or found['fn'] == 'identity':
        column = found['plain'] or found['col']
        return quoted_name(column), column
    if kind == 'delta':
        raise SparkRunError(f"{where}: partition_by {text}: Delta partitions by a column's "
                            'values.')
    if found['fn']:
        return f"{found['fn']}s({quoted_name(found['col'])})", found['col']
    return f"{found['nfn']}({found['n']}, {quoted_name(found['ncol'])})", found['ncol']


def sink_target(sink: Dict[str, Any], plan: Dict[str, Any],
                environ: Mapping[str, str]) -> Dict[str, Any]:
    """
    What one of the plan's sinks writes to: Kafka's writer options, or an Iceberg or Delta
    table (its name in Spark SQL, how to create it, and for Iceberg the catalog's settings).
    """
    kind = sink.get('kind') or 'kafka'
    if kind not in TABLE_KINDS:
        return dict(kind='kafka', options=sink_options(sink, environ))
    where = f"Sink {sink['name']}"
    config = resolve(sink['config'], environ, where)
    table = str(config.get('table') or '').strip()
    columns = {name: sql_type(kind, name, text, where)
               for name, text in (config.get('columns') or {}).items()}
    partitions = [partition_sql(kind, text, where)
                  for text in partition_items(config.get('partition_by'))]
    create = flag(config.get('create_table'), False,
                  f"Sink {sink['name']}: the create_table setting")
    target = dict(kind=kind, sink=sink['name'], create=create,
                  columns=columns, partitions=partitions, conf={},
                  app_id=f"mageml-{plan['pipeline_uuid']}-{sink['name']}")
    if kind == 'iceberg':
        catalog = {k: v for k, v in (config.get('catalog') or {}).items() if v is not None}
        parts = [p for p in table.split('.') if p]
        if len(parts) < 2:
            raise SparkRunError(f'{where} needs table with its namespace, such as '
                                'analytics.events.')
        if not catalog.get('uri'):
            raise SparkRunError(f"{where} needs catalog.uri, the REST catalog's URL.")
        name = 'mageml_' + re.sub(r'[^A-Za-z0-9_]', '_', sink['name'])
        catalog.setdefault('type', 'rest')
        target['conf'] = {f'spark.sql.catalog.{name}': 'org.apache.iceberg.spark.SparkCatalog',
                          **{f'spark.sql.catalog.{name}.{k}': str(v).lower()
                             if isinstance(v, bool) else str(v) for k, v in catalog.items()}}
        target['namespace'] = '.'.join(quoted_name(p) for p in [name, *parts[:-1]])
        target['table'] = '.'.join(quoted_name(p) for p in [name, *parts])
        return target
    if not table:
        raise SparkRunError(f'{where} needs table: where the Delta table is.')
    # Spark's Hadoop file systems name S3 s3a.
    path = 's3a://' + table[len('s3://'):] if table.startswith('s3://') else table
    target['table'] = f'delta.{quoted_name(path)}'
    target['path'] = path
    return target


def trigger_seconds(plan: Dict[str, Any]) -> float:
    return max(float((plan['source'].get('batch') or {}).get('max_wait_ms') or 1000) / 1000,
               0.1)


def chain_runner(plan: Dict[str, Any], worker_source: str) -> Callable:
    """
    A function that runs the stream's blocks on one batch, by the engine's worker code
    (runtime/worker.py): raw Kafka values, keys and headers in, and the sinks' rows out as
    columns (target, key, value, headers), with the worker's result. With a dead-letter sink,
    a message a block fails on goes out as it came, with `mage-stream` and `mage-error`
    headers, as on the engine; when every message of a batch fails, or a block does not
    load, the batch fails. `extra` adds to the worker's request (keyed state, timers).
    Everything it needs travels in it: Spark's Python workers run it without this module.
    """
    chain = [dict(b) for b in plan['chain']]
    # With a window, the blocks' output is the window's input.
    outputs = list(plan['window']['upstream']) if plan.get('window') else \
        list(dict.fromkeys(s['after'] for s in plan['sinks']))
    variables = dict(plan.get('variables') or {})
    isolate = bool(plan.get('dead_letter'))
    stream_name = plan['pipeline_uuid'].encode()
    loaded = {}

    def worker_and_chain():
        import hashlib
        import sys as sys_module
        import tempfile
        import types

        if 'worker' in loaded:
            return loaded['worker'], loaded['chain']
        digest = hashlib.sha256(worker_source.encode()).hexdigest()[:16]
        name = f'mageml_stream_worker_{digest}'
        worker = sys_module.modules.get(name)
        if worker is None:
            worker = types.ModuleType(name)
            # Its tracebacks leave out its own frames by this name.
            worker.__file__ = 'mageml_stream_worker.py'
            exec(compile(worker_source, worker.__file__, 'exec'), worker.__dict__)
            worker.mageml_block_files = {}
            sys_module.modules[name] = worker
        files = worker.mageml_block_files
        request_chain = []
        for block in chain:
            key = hashlib.sha256(block['code'].encode()).hexdigest()
            if key not in files:
                folder = tempfile.mkdtemp(prefix='mageml-block-')
                path = f"{folder}/{block['uuid']}.py"
                with open(path, 'w', encoding='utf-8') as file:
                    file.write(block['code'])
                files[key] = path
            request_chain.append(dict(
                uuid=block['uuid'], file=files[key], sha256=key, upstream=block['upstream'],
                configuration=block['configuration'],
            ))
        loaded.update(worker=worker, chain=request_chain)
        return worker, request_chain

    def run_batch(raw, keys=None, headers=None, extra=None):
        import json as json_module

        worker, request_chain = worker_and_chain()
        messages = []
        for value in raw:
            text = value.decode('utf-8', errors='replace') if value is not None else ''
            try:
                messages.append(json_module.loads(text))
            except ValueError:
                # Text that is not JSON reaches the blocks as text, as on the engine.
                messages.append(text)
        try:
            result = worker.run_stream_batch(dict(
                chain=request_chain, messages=messages, outputs=outputs,
                kwargs=variables, isolate=isolate, **(extra or {}),
            ))
        except worker.BlockError as error:
            raise RuntimeError(
                f'Block {error.block_uuid} failed ({error.phase}): {error}\n{error.details}'
            ) from None
        rows = dict(target=[], key=[], value=[], headers=[])
        for target in outputs:
            for message in result['outputs'].get(target) or []:
                rows['target'].append(target)
                rows['key'].append(None)
                rows['value'].append(json_module.dumps(
                    message, allow_nan=False, default=worker._json_default).encode())
                rows['headers'].append(None)
        for failure in result.get('failures') or []:
            row = failure['row']
            error = f"{failure.get('block_uuid') or 'a block'}: {failure['message']}"
            rows['target'].append(DEAD_LETTER)
            rows['key'].append(keys[row] if keys else None)
            rows['value'].append(raw[row])
            rows['headers'].append(list((headers[row] if headers else None) or []) + [
                dict(key='mage-stream', value=stream_name),
                dict(key='mage-error', value=error.encode()),
            ])
        return rows, result

    return run_batch


def blocks_function(plan: Dict[str, Any], worker_source: str) -> Callable:
    """The function mapInArrow runs on each partition's batches (chain_runner)."""
    run_batch = chain_runner(plan, worker_source)

    def run(batches: Iterator) -> Iterator:
        import pyarrow as pa

        header = pa.struct([('key', pa.string()), ('value', pa.binary())])
        schema = pa.schema([('target', pa.string()), ('key', pa.binary()),
                            ('value', pa.binary()), ('headers', pa.list_(header))])
        for batch in batches:
            raw = batch.column('value').to_pylist()
            if not raw:
                continue
            keys = batch.column('key').to_pylist() if 'key' in batch.schema.names else None
            headers = batch.column('headers').to_pylist() \
                if 'headers' in batch.schema.names else None
            rows, _ = run_batch(raw, keys, headers)
            yield pa.RecordBatch.from_pydict(rows, schema=schema)

    return run


def keyed_processor(plan: Dict[str, Any], worker_source: str, event_time: bool = False,
                    emit_event: Optional[Dict[str, Any]] = None):
    """
    A transformWithState processor for a stream with keyed state (`state_key`): Spark
    groups the source's messages by the key, and per key the processor runs the blocks on
    the key's messages, in their partition and offset order, with the key's state and timers
    as the engine gives them (kwargs state, timers, fired, watermark). Each stateful block's
    value and timer of the key are in Spark's state store, saved with the checkpoint; a
    timer that expires runs the blocks with the key among the fired ones. With the stream's
    event time (`time`), timers and the blocks' watermark are the query's watermark, as the
    engine judges them by its watermark; otherwise the time batches arrive.
    """
    from pyspark.sql import Row
    from pyspark.sql.streaming.stateful_processor import StatefulProcessor

    run_batch = chain_runner(plan, worker_source)
    stateful = list(plan['state']['blocks'])

    def output_event_time(value: bytes, time: Dict[str, Any]):
        """An output message's event time, as a window after the blocks reads it: the time
        settings' field, in milliseconds, seconds or RFC 3339 text; None without one."""
        import datetime as dt
        import json as json_module

        try:
            found = json_module.loads(value)
            for part in str(time['field']).split('.'):
                found = found[part]
            if time.get('format') == 'rfc3339':
                moment = dt.datetime.fromisoformat(str(found))
                return moment if moment.tzinfo else moment.replace(tzinfo=dt.timezone.utc)
            seconds = float(found) / (1 if time.get('format') == 'epoch_s' else 1000)
            return dt.datetime.fromtimestamp(seconds, tz=dt.timezone.utc)
        except (ValueError, TypeError, KeyError, IndexError, OverflowError):
            return None

    def clock(timer_values) -> int:
        if event_time:
            # Before the first batch has moved it, Spark's watermark is 0: nothing is due.
            return timer_values.getCurrentWatermarkInMs()
        return timer_values.getCurrentProcessingTimeInMs()

    class KeyedChain(StatefulProcessor):
        def init(self, handle):
            self.handle = handle
            # JSON: each block's value for the key, and each block's timer (milliseconds).
            self.values = handle.getValueState('values', 'value string')
            self.timers = handle.getValueState('timers', 'value string')

        def _read(self, state):
            import json as json_module

            return json_module.loads(state.get()[0]) if state.exists() else {}

        def _write(self, state, value):
            import json as json_module

            if value:
                state.update((json_module.dumps(value),))
            elif state.exists():
                state.clear()

        def _run(self, key, raw, keys, headers, fired, now, timers):
            values = self._read(self.values)
            extra = dict(
                state={b: ({key: values[b]} if b in values else {}) for b in stateful},
                timers={b: ({key: timers[b]} if b in timers else {}) for b in stateful},
                fired=fired, watermark=now,
            )
            rows, result = run_batch(raw, keys, headers, extra)
            for block, changed in (result.get('state_updates') or {}).items():
                if key in changed:
                    if changed[key] is None:
                        values.pop(block, None)
                    else:
                        values[block] = changed[key]
            registered = set(timers.values())
            for block, changed in (result.get('timer_updates') or {}).items():
                if key not in changed:
                    continue
                if changed[key] is None:
                    timers.pop(block, None)
                else:
                    timers[block] = int(changed[key])
            for at in registered - set(timers.values()):
                self.handle.deleteTimer(at)
            for at in set(timers.values()) - registered:
                self.handle.registerTimer(at)
            self._write(self.values, values)
            self._write(self.timers, timers)
            for i in range(len(rows['target'])):
                if emit_event is None:
                    yield Row(target=rows['target'][i], key=rows['key'][i],
                              value=rows['value'][i], headers=rows['headers'][i])
                else:
                    # A window follows: each output's event time, for its watermark.
                    yield Row(target=rows['target'][i], key=rows['key'][i],
                              value=rows['value'][i], headers=rows['headers'][i],
                              _mageml_event=output_event_time(rows['value'][i], emit_event))

        def handleInputRows(self, key, rows, timerValues):
            ordered = sorted(rows, key=lambda r: (r['partition'], r['offset']))
            yield from self._run(
                key[0], [r['value'] for r in ordered], [r['key'] for r in ordered],
                [r['headers'] for r in ordered], {},
                clock(timerValues), self._read(self.timers),
            )

        def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
            at = expiredTimerInfo.getExpiryTimeInMs()
            timers = self._read(self.timers)
            fired = {b: {key[0]: t} for b, t in timers.items() if t <= at}
            # A timer that fired is removed unless the block sets it again, as on the engine.
            remaining = {b: t for b, t in timers.items() if b not in fired}
            yield from self._run(key[0], [], None, None, fired, clock(timerValues), remaining)

        def close(self):
            pass

    return KeyedChain()


# A window's start and end as the engine writes them: UTC, milliseconds, Z.
ISO_MILLIS = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"


def event_time_column(time: Dict[str, Any]):
    """The event time the stream reads (its `time` settings), as the engine reads it: a field
    in milliseconds, seconds or RFC 3339 text, or the Kafka timestamp without a field."""
    from pyspark.sql import functions as F

    if not time.get('field'):
        return F.col('timestamp')
    raw = F.get_json_object(F.col('value').cast('string'), f"$.{time['field']}")
    if time.get('format') == 'rfc3339':
        return raw.try_cast('timestamp')
    number = raw.try_cast('double')
    if time.get('format') == 'epoch_s':
        number = number * 1000
    return F.timestamp_millis(number.cast('bigint'))


def window_frame(frame, plan: Dict[str, Any], event_column: Optional[str] = None):
    """
    The window block as Spark's aggregation (the session's time zone is UTC): the event time
    the stream reads, a watermark its lateness behind, and per key and window the engine's
    aggregates, written as the engine writes them: the key (`key`, or key_as), window_start,
    window_end, then each aggregate. A key is its field's text (a string as it is, other
    values as JSON, "null" when missing); count counts every event, sum is 0.0 without
    numbers, min, max and avg are null without them; a number may be text.
    """
    from pyspark.sql import functions as F

    spec = plan['window']['spec']
    time = plan.get('time') or {}
    value = F.col('value').cast('string')

    def field(column, path):
        return F.get_json_object(column, f'$.{path}')

    event = F.col(event_column) if event_column else event_time_column(time)
    key = F.coalesce(field(value, spec['key']), F.lit('null')) if spec.get('key') \
        else F.lit('')
    events = frame.select(event.alias('_event'), key.alias('_key'), value.alias('_value')) \
        .where(F.col('_event').isNotNull())
    if not event_column:
        # After keyed state, the watermark comes with its output's event time column.
        events = events.withWatermark('_event',
                                      f"{int(time.get('lateness_ms') or 0)} milliseconds")
    kind = spec['kind']
    if kind['type'] == 'tumbling':
        window = F.window('_event', f"{kind['size_ms']} milliseconds")
    elif kind['type'] == 'hopping':
        window = F.window('_event', f"{kind['size_ms']} milliseconds",
                          f"{kind['slide_ms']} milliseconds")
    else:
        window = F.session_window('_event', f"{kind['gap_ms']} milliseconds")
    aggregates = []
    for index, (_name, function) in enumerate(spec['aggregates']):
        if function == 'count':
            aggregate = F.count(F.lit(1))
        else:
            ((kind_of, path),) = function.items()
            text = field(F.col('_value'), path)
            number = text.try_cast('double')
            if kind_of == 'sum':
                aggregate = F.coalesce(F.sum(number), F.lit(0.0))
            elif kind_of == 'min':
                aggregate = F.min(number)
            elif kind_of == 'max':
                aggregate = F.max(number)
            elif kind_of == 'avg':
                aggregate = F.avg(number)
            else:
                aggregate = F.size(F.collect_set(text))
        aggregates.append(aggregate.alias(f'_a{index}'))
    grouped = events.groupBy(window.alias('_window'), F.col('_key')).agg(*aggregates)
    fields = []
    if spec.get('key'):
        fields.append(F.col('_key').alias(spec.get('key_as') or 'key'))
    fields += [
        F.date_format(F.col('_window.start'), ISO_MILLIS).alias('window_start'),
        F.date_format(F.col('_window.end'), ISO_MILLIS).alias('window_end'),
    ]
    fields += [F.col(f'_a{index}').alias(name)
               for index, (name, _) in enumerate(spec['aggregates'])]
    return grouped.select(
        (F.col('_key') if spec.get('key') else F.lit(None).cast('string')).alias('key'),
        F.to_json(F.struct(*fields), {'ignoreNullFields': 'false'}).alias('value'),
    )


def spark_session_class():
    import warnings

    try:
        with warnings.catch_warnings():
            # pyspark warns about pandas 3 on import; mapInArrow does not use pandas.
            warnings.filterwarnings('ignore', message='PySpark does not yet fully support pandas')
            from pyspark.sql import SparkSession
            from pyspark.sql.connect import (  # noqa: F401 - imported here, warned once
                functions,
            )
    except ImportError:
        raise SparkRunError('Spark Connect needs PySpark: run with uv run --with '
                            '"pyspark[connect]>=4.1", or install mage-ml[spark-connect].') from None
    return SparkSession


def start(plan: Dict[str, Any], remote: str, checkpoint: str,
          environ: Optional[Mapping[str, str]] = None, worker_source: Optional[str] = None):
    """Starts the query on the Spark Connect server; returns (session, query)."""
    environ = os.environ if environ is None else environ
    if not checkpoint:
        raise SparkRunError('A checkpoint location is required: Spark keeps the stream\'s '
                            'positions there.')
    if worker_source is None:
        worker_source = (HERE / 'worker.py').read_text(encoding='utf-8')
    source = source_options(plan, environ)
    targets = [(s['after'], sink_target(s, plan, environ)) for s in plan['sinks']]
    if plan.get('dead_letter'):
        targets.append((DEAD_LETTER, dict(kind='kafka', options=sink_options(
            plan['dead_letter'], environ))))
    # One Kafka sink writes with Spark's Kafka sink; tables and several sinks in foreachBatch.
    native = len(targets) == 1 and targets[0][1]['kind'] == 'kafka'
    session = spark_session_class()
    spark = session.builder.remote(remote).getOrCreate()
    for _, target in targets:
        # An Iceberg sink's catalog, which the query's session inherits.
        for key, value in target.get('conf', {}).items():
            spark.conf.set(key, value)
    reader = spark.readStream.format('kafka').option('includeHeaders', 'true')
    for key, value in source.items():
        reader = reader.option(key, value)
    if plan.get('window'):
        # Window boundaries and their text are in UTC, as on the engine.
        spark.conf.set('spark.sql.session.timeZone', 'UTC')
        frame = reader.load()
        if plan.get('state'):
            # Keyed state before the window: its output carries its event time, with the
            # watermark Spark passes on to the window.
            frame = keyed_frame(spark, frame, plan, worker_source, before_window=True)
            frame = window_frame(frame, plan, event_column='_mageml_event')
        else:
            if plan['window']['upstream']:
                frame = frame.select('key', 'value', 'headers').mapInArrow(
                    blocks_function(plan, worker_source), OUTPUT_SCHEMA,
                )
            frame = window_frame(frame, plan)
        if native:
            writer = frame.writeStream.format('kafka').outputMode('append')
            for key, value in targets[0][1]['options'].items():
                writer = writer.option(key, value)
        else:
            writer = frame.writeStream.outputMode('append').foreachBatch(
                write_batch(targets, checkpoint, every_target_gets_all=True))
        return spark, _started(writer, plan, checkpoint)
    if plan.get('state'):
        frame = keyed_frame(spark, reader.load(), plan, worker_source)
    else:
        frame = reader.load().select('key', 'value', 'headers').mapInArrow(
            blocks_function(plan, worker_source), OUTPUT_SCHEMA,
        )
    if native:
        writer = frame.select('value').writeStream.format('kafka')
        for key, value in targets[0][1]['options'].items():
            writer = writer.option(key, value)
    else:
        writer = frame.writeStream.foreachBatch(write_batch(targets, checkpoint))
    return spark, _started(writer, plan, checkpoint)


def keyed_frame(spark, frame, plan: Dict[str, Any], worker_source: str,
                before_window: bool = False):
    """
    The source's messages grouped by the state key through the keyed processor
    (transformWithState). With event time, the input's watermark is its lateness behind the
    latest event and timers follow it; before a window, each output carries its event time
    (`_mageml_event`), which Spark makes the window's event time and watermark.
    """
    from pyspark.sql import functions as F

    # transformWithState keeps its state in RocksDB.
    spark.conf.set('spark.sql.streaming.stateStore.providerClass', ROCKSDB_STATE_STORE)
    value = F.col('value').cast('string')
    # The key as the engine reads it: a string as it is, other values as JSON text.
    key = F.coalesce(F.get_json_object(value, f"$.{plan['state']['key']}"), F.lit('null'))
    time = plan.get('time')
    columns = ['key', 'value', 'headers', 'partition', 'offset', key.alias('_mageml_key')]
    if time:
        # Event-time timers: Spark's watermark, its lateness behind the latest event.
        frame = (
            frame.select(*columns, event_time_column(time).alias('_mageml_event'))
            .where(F.col('_mageml_event').isNotNull())
            .withWatermark('_mageml_event', f"{int(time.get('lateness_ms') or 0)} milliseconds")
        )
    else:
        frame = frame.select(*columns)
    processor = keyed_processor(plan, worker_source, event_time=bool(time),
                                emit_event=time if before_window else None)
    if before_window:
        return frame.groupBy('_mageml_key').transformWithState(
            processor, OUTPUT_SCHEMA + ', _mageml_event timestamp', 'Append', 'EventTime',
            eventTimeColumnName='_mageml_event',
        )
    return frame.groupBy('_mageml_key').transformWithState(
        processor, OUTPUT_SCHEMA, 'Append', 'EventTime' if time else 'ProcessingTime',
    )


def _started(writer, plan: Dict[str, Any], checkpoint: str):
    return (
        writer.option('checkpointLocation', checkpoint)
        .queryName(plan['pipeline_uuid'])
        .trigger(processingTime=f'{trigger_seconds(plan)} seconds')
        .start()
    )


def write_batch(targets, checkpoint: str, every_target_gets_all: bool = False):
    """
    foreachBatch's function: each target's rows (a window's results go to every target),
    written to its Kafka topic or appended to its table. A batch that fails is written
    again: Kafka sinks get it at least once, as on the engine; a table gets it once, as the
    batch's commit names the query (from the checkpoint) and the batch, and a batch already
    committed is not appended again (Iceberg: the snapshot property mageml.batch; Delta:
    txnAppId and txnVersion).

    A missing table with create_table is created from the batch's first messages, with the
    engine's rules (MageML's table_rows.py): integers BIGINT, other numbers
    DOUBLE, booleans, the rest and fields whose values disagree STRING; columns override.
    Everything is defined in here: Spark's Python workers run it without this module.
    """
    found_query = {}

    def query_id(spark):
        # Spark writes the query's id in the checkpoint before its first batch; a new
        # checkpoint is a new query, whose batches count from 0 again.
        if 'id' not in found_query:
            import json as json_module

            line = spark.read.text(f'{checkpoint.rstrip("/")}/metadata').first()[0]
            found_query['id'] = json_module.loads(line)['id']
        return found_query['id']

    def inferred(values, declared):
        import json as json_module

        seen = {}
        for text in values:
            try:
                row = json_module.loads(text)
            except (TypeError, ValueError):
                continue
            if not isinstance(row, dict):
                continue
            for name, value in row.items():
                if value is None:
                    continue
                if isinstance(value, bool):
                    kind = 'BOOLEAN'
                elif isinstance(value, int):
                    kind = 'BIGINT'
                elif isinstance(value, float):
                    kind = 'DOUBLE'
                else:
                    kind = 'STRING'
                known = seen.get(name)
                if known is None or known == kind:
                    seen[name] = kind
                elif {known, kind} == {'BIGINT', 'DOUBLE'}:
                    seen[name] = 'DOUBLE'
                else:
                    seen[name] = 'STRING'
        for name in declared:
            seen.setdefault(name, 'STRING')
        return {name: declared.get(name, kind) for name, kind in seen.items()}

    def schema_of(spark, target):
        try:
            return spark.table(target['table']).schema
        except Exception as error:
            text = str(error)
            if 'NOT_FOUND' in text or 'not a Delta table' in text or 'DOES_NOT_EXIST' in text \
                    or 'doesn\'t exist' in text:
                return None
            raise

    def create(spark, target, values):
        def quoted(name):
            return '`' + str(name).replace('`', '``') + '`'

        sample = [r[0] for r in values.limit(1000).collect()]
        columns = inferred(sample, target['columns'])
        if not columns:
            raise RuntimeError(f"Sink {target['sink']}: the first messages have no fields to "
                               'make the table\'s columns of.')
        for _, column in target['partitions']:
            if column not in columns:
                raise RuntimeError(f"Sink {target['sink']}: partition_by {column}: the first "
                                   f'messages have no {column}; give its type under columns.')
        if target['kind'] == 'iceberg':
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {target['namespace']}")
        partitioned = ''
        if target['partitions']:
            partitioned = ' PARTITIONED BY (' + ', '.join(
                term for term, _ in target['partitions']) + ')'
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {target['table']} ("
            + ', '.join(f'{quoted(n)} {t}' for n, t in columns.items())
            + f") USING {target['kind']}{partitioned}"
        )

    def write_table(rows, target, batch_id):
        from pyspark.sql import functions as F

        spark = rows.sparkSession
        values = rows.select(F.col('value').cast('string').alias('value'))
        if values.isEmpty():
            return
        schema = schema_of(spark, target)
        if schema is None:
            if not target['create']:
                raise RuntimeError(f"Sink {target['sink']}: table {target['table']} does not "
                                   'exist; create it, or set create_table: true.')
            create(spark, target, values)
            schema = spark.table(target['table']).schema
        batch = f'{query_id(spark)}:{batch_id}'
        table = values.select(
            F.from_json('value', schema, {'mode': 'FAILFAST'}).alias('_row'),
        ).select('_row.*')
        if target['kind'] == 'iceberg':
            done = spark.sql(
                f"SELECT 1 FROM {target['table']}.snapshots "
                f"WHERE summary['mageml.batch'] = '{batch}' LIMIT 1"
            )
            if not done.isEmpty():
                return
            (table.writeTo(target['table'])
             .option('snapshot-property.mageml.batch', batch)
             .option('snapshot-property.mageml.stream', target['sink'])
             .append())
        else:
            (table.write.format('delta').mode('append')
             .option('txnAppId', f"{target['app_id']}-{query_id(spark)}")
             .option('txnVersion', batch_id)
             .save(target['path']))

    def write(frame, batch_id):
        frame.persist()
        try:
            for after, target in targets:
                rows = frame if every_target_gets_all else frame.where(frame.target == after)
                if target['kind'] != 'kafka':
                    write_table(rows, target, batch_id)
                    continue
                if every_target_gets_all:
                    rows = rows.select('key', 'value')
                elif after == DEAD_LETTER:
                    rows = rows.select('key', 'value', 'headers')
                else:
                    rows = rows.select('value')
                writer = rows.write.format('kafka')
                for key, value in target['options'].items():
                    writer = writer.option(key, value)
                writer.save()
        finally:
            frame.unpersist()

    return write


def progress_line(progress: Optional[Dict[str, Any]]) -> Optional[str]:
    """One line of a query's last progress: its batch, rows and rates."""
    if not progress:
        return None
    if isinstance(progress, str):
        progress = json.loads(progress)
    # An idle batch's progress has the keys with null values: it printed 'None rows in'.
    rows = progress.get('numInputRows') or 0
    rate = progress.get('inputRowsPerSecond') or 0
    processed = progress.get('processedRowsPerSecond') or 0
    sink = (progress.get('sink') or {}).get('numOutputRows')
    line = (f"batch {progress.get('batchId')}: {rows} rows in, {rate:.0f}/s arriving, "
            f'{processed:.0f}/s processed')
    if sink is not None and sink >= 0:
        line += f', {sink} rows out'
    return line


def python_version_check(spark) -> Optional[str]:
    """Why the server's Python workers cannot run the blocks, or None."""
    def versions(batches):
        import sys as sys_module

        import pyarrow as pa
        for _ in batches:
            yield pa.RecordBatch.from_pydict({'version': [
                f'{sys_module.version_info[0]}.{sys_module.version_info[1]}',
            ]})

    try:
        found = spark.range(1).mapInArrow(versions, 'version string').collect()[0]['version']
    except Exception as error:
        return f'The server could not run Python with pyarrow: {str(error).splitlines()[0]}'
    mine = f'{sys.version_info[0]}.{sys.version_info[1]}'
    if found != mine:
        return f'The server\'s Python workers run {found}; the blocks need {mine}.'
    return None


def serve_health(port: int, query) -> None:
    """GET /healthz: 200 with the query's id and last batch while it is active, else 503."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Health(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server's name
            if self.path.split('?')[0] != '/healthz':
                self.send_response(404)
                self.end_headers()
                return
            active = bool(query.isActive)
            progress = query.lastProgress if active else None
            body = json.dumps(dict(
                status='ok' if active else 'stopped', query=str(query.id),
                batch=(progress or {}).get('batchId'),
            )).encode()
            self.send_response(200 if active else 503)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('0.0.0.0', port), Health)
    threading.Thread(target=server.serve_forever, daemon=True).start()


def run(plan: Dict[str, Any], remote: str, checkpoint: str,
        environ: Optional[Mapping[str, str]] = None, every: float = 10,
        log: Callable[[str], None] = print, stop: Optional[threading.Event] = None,
        worker_source: Optional[str] = None) -> int:
    """
    Starts the query and watches it until it fails (1) or `stop` is set (0, the query
    stopped). Progress every `every` seconds.
    """
    stop = stop or threading.Event()
    spark, query = start(plan, remote, checkpoint, environ, worker_source)
    problem = python_version_check(spark)
    if problem:
        query.stop()
        log(problem)
        return 1
    log(f"Started {plan['pipeline_uuid']} on {remote} (query {query.id}).")
    health_port = os.environ.get('MAGE_SPARK_HEALTH_PORT')
    if health_port:
        serve_health(int(health_port), query)
    last, next_line = None, time.monotonic() + every
    while query.isActive and not stop.wait(0.5):
        if time.monotonic() < next_line:
            continue
        next_line = time.monotonic() + every
        progress = query.lastProgress
        # A line per new batch: an idle stream stays quiet.
        if progress and progress.get('batchId') != last:
            log(progress_line(progress))
            last = progress.get('batchId')
    if stop.is_set():
        query.stop()
        log('Stopped; the next start continues from the checkpoint.')
        return 0
    error = query.exception()
    log(f"The query stopped: {str(error).splitlines()[0] if error else 'without an error'}")
    return 1


def main() -> int:
    plan_path = Path(os.environ.get('MAGE_SPARK_PLAN') or HERE / 'plan.json')
    remote = os.environ.get('MAGE_SPARK_REMOTE')
    checkpoint = os.environ.get('MAGE_SPARK_CHECKPOINT')
    if not remote or not checkpoint:
        print('Set MAGE_SPARK_REMOTE (sc://host:15002) and MAGE_SPARK_CHECKPOINT.',
              file=sys.stderr)
        return 2
    plan = json.loads(plan_path.read_text(encoding='utf-8'))
    stop = threading.Event()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda *_: stop.set())
    try:
        return run(plan, remote, checkpoint, every=float(
            os.environ.get('MAGE_SPARK_PROGRESS_SECONDS') or 10), stop=stop,
            log=lambda line: print(line, flush=True))
    except SparkRunError as error:
        print(str(error), file=sys.stderr, flush=True)
        return 2


if __name__ == '__main__':
    sys.exit(main())
