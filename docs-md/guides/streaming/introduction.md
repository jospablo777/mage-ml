# Overview

Streaming pipelines in MageML process data as it arrives, rather than in batches at scheduled intervals. Use them for real-time analytics, monitoring, and other cases where data must be processed right away.

## Introduction

Each streaming pipeline has three components:
- Source: The data stream source to consume message from.
- Transformer: Python, Rust or R code that changes each message before it is written to the destination.
- Sink (destination): The data stream destination to write message to.

Check out this [tutorial](tutorials/streaming-pipeline.md#create-a-new-pipeline) to set up an example streaming pipeline.

You can build a streaming pipeline with one source, multiple transformers, and multiple sinks. Here is an example streaming
pipeline:

```mermaid
flowchart LR
  source["Source<br/>Kafka topic"] --> clean["Transformer<br/>drops test messages"]
  clean --> enrich["Transformer<br/>adds the customer"]
  enrich --> postgres["Sink<br/>PostgreSQL table"]
  clean --> archive["Sink<br/>files on S3"]
```

## Supported sources
- [ActiveMQ](sources/activemq.md)
- [Amazon SQS](sources/amazon-sqs.md)
- [Azure Event Hub](sources/azure-event-hub.md)
- [Google Cloud PubSub](sources/google-cloud-pubsub.md)
- [InfluxDB](sources/influxdb.md)
- [Kafka](sources/kafka.md)
- [Kinesis](sources/kinesis.md)
- [MongoDB (change streams)](sources/mongodb.md)
- [NATS JetStream](sources/nats.md)
- [PostgreSQL (logical replication)](sources/postgres.md)
- [RabbitMQ](sources/rabbitmq.md)

## Supported sinks (destinations)

- [ActiveMQ](destinations/activemq.md)
- [Amazon S3](destinations/amazon-s3.md)
- [Azure Data Lake](destinations/azure_data_lake.md)
- [BigQuery](destinations/bigquery.md)
- [ClickHouse](destinations/clickhouse.md)
- [Delta Lake](destinations/delta.md)
- [DuckDB](destinations/duckdb.md)
- [Dummy](destinations/dummy.md)
- [Elasticsearch](destinations/elasticsearch.md)
- [Google Cloud PubSub](destinations/google-cloud-pubsub.md)
- [Google Cloud Storage](destinations/google-cloud-storage.md)
- [Apache Iceberg](destinations/iceberg.md)
- [InfluxDB](destinations/influxdb.md)
- [Kafka](destinations/kafka.md)
- [Kinesis](destinations/kinesis.md)
- [MongoDB](destinations/mongodb.md)
- [Microsoft SQL Server](destinations/mssql.md)
- [MySQL](destinations/mysql.md)
- [NATS JetStream](destinations/nats.md)
- [Opensearch](destinations/opensearch.md)
- [Oracle Database](destinations/oracledb.md)
- [Postgres](destinations/postgres.md)
- [RabbitMQ](destinations/rabbitmq.md)
- [Redshift](destinations/redshift.md)
- [Snowflake](destinations/snowflake.md)
- [Trino](destinations/trino.md)

## Start from a template

**New > Streaming** asks where the pipeline starts from: Kafka, RabbitMQ, NATS JetStream, a
webhook (HTTP) or PostgreSQL changes, or empty. A template adds the source, with its
connection settings read from the environment (`KAFKA_BOOTSTRAP`, `PGHOST` and so on), a
Python transformer, a sink that prints, and a sample named `example`, so the transformer runs
on the sample with the first ⌘↵. Fill in the variables to run the stream, and replace the
printing sink with a real one when the output looks right.

## Develop blocks on sample messages

Write and test a transformer on real messages without starting the stream.

1. Open the **Samples** tab in the right panel. **Capture** reads the newest (or the first)
   messages from a Kafka source without joining its consumer group, or from a NATS JetStream
   source with an ephemeral consumer that acknowledges nothing, so a running stream keeps its
   position. Queue sources (RabbitMQ, SQS, ActiveMQ, Pub/Sub, IBM MQ) take messages away from
   other consumers when read: write or paste their samples. **Keep samples out of Git** is on by default, since captured messages can hold
   real data. You can also paste messages, as JSON lines or a JSON array, or edit a sample.
2. In a transformer (Python, Rust or R), press **⌘↵** (Ctrl+Enter), or the play button **Run on
   sample**. The blocks from the source down to it run on the chosen sample, with the same
   workers an exported service uses. Below the block you see what it changed (fields added,
   removed and changed, with how many messages each, or how many messages it dropped), the
   input and output messages side by side, each block's time and what the blocks printed.
3. When a block fails, the error and its traceback show in full, and the first message that
   fails on its own is marked in the input.

A capture replaces secret fields with `<redacted>` before the sample is written: fields whose
name or last part says so (`password`, `access_token`, `api_key`, `card_number`, `ssn` and the
like; `token_count` is kept), and the fields the source lists:

```yaml
connector_type: kafka
topic: orders
consumer_group: scoring
secret_fields: [customer.email, customer.phone]   # dotted paths, or a field name anywhere
```

The capture says which fields it redacted. `secret_fields` is read by capture only; the
pipeline and the exported service read the messages as they are.

Samples are JSON lines files in `pipelines/<pipeline>/samples/`. A block's top-level code, such
as loading a model, runs again only when its file changes, so repeat runs are fast.

A block's `@test` functions run on its output of each sample: in **Run on sample**, in `mage
service test`, and before a deployment. They do not run on live messages. To refuse a live
message, raise an error for it in the block: it goes to the dead-letter sink.

```python
@test
def test_every_total_is_positive(output, *args) -> None:
    assert all(order['total_cents'] > 0 for order in output), 'an order has no total'
```

## Test pipeline execution
After finishing configuring the streaming pipeline, you can click the button `Execute pipeline` to test streaming pipeline execution.

A run from the editor is a development run, and it never moves production's position:

- A Kafka source reads with the consumer group `<group>-dev-<user>`, a PostgreSQL change
  source with the slot `<slot>_dev_<user>` (drop it when you are done: a slot keeps the
  server's log until it is read), and a NATS source with the consumer `<name>-dev-<user>`.
  Python checkpoints (Kinesis, MongoDB) go to a folder of their own.
- Queues (RabbitMQ, SQS, ActiveMQ, Pub/Sub, IBM MQ) have no position to fork: what the run
  acknowledges leaves the queue, and the run says so. Point the source at a development
  queue to keep production's messages.
- The sinks are real, so the editor names them and asks before the run starts; the server
  refuses a run whose sinks were not confirmed.

`mage service run` reads with the same development positions. Triggers and deployed services
use the configured ones.

**Execute pipeline** in the editor runs the pipeline on the local engine too, as a trigger
does, with these development positions, from `.mage/dev-exec/<pipeline>/`: the engine's log,
what each block prints included, shows in the pipeline's output. A pipeline the engine
cannot run (see [Run pipeline in production](#run-pipeline-in-production)) runs on Python.

## How the stream runs

The **Compile** panel of a streaming pipeline shows how the engine runs it: the source, the
runs of blocks in one language (each run handles a batch in one process: one call to the
Python worker, or one Rust program or R session kept running), the language boundaries where
messages cross as JSON, the sinks, the batch size, the dead-letter sink, and the positions a
development run reads with. Problems that would stop the stream, such as a connector the
engine does not run or a missing setting, show there before Start.

## Run on the local engine

The **Run** tab of a streaming pipeline starts it on the local engine, the one exported
services run on, without a trigger: **Start on the local engine** names the sinks the run
writes and asks first, then the panel shows the state, messages read and written per second
and the lag over the last minute, the totals (batches, retries, dead-lettered messages,
alerts), each block's messages in and out, median and 95th percentile time per batch and
errors, and the engine's log. **Tap** shows the last 50 messages at the source or at any
block, refreshed every second, with secret fields redacted; only development runs keep
them. While the stream runs, the dependency graph shows each block's
messages in and out and p95 time on its node. The run refuses to start when a variable the
blocks need is not set, and names it. **Pause** stops reading and lets the work in flight
finish; **Resume** and **Stop** do what they say.

**Check connections** asks the engine whether the source and each sink answer, with the
settings a development run uses, before you start it. The check only reads: it never joins a
consumer group, takes a message or writes.

| Connector | What the check reports |
| --- | --- |
| Kafka | The brokers reached; each topic's partitions, messages kept and retention; the consumer group's lag, or that it has no position yet and where it would start. A sink's missing topic is a warning: the brokers may create it |
| PostgreSQL sink | The table and its columns, or that the first batch makes it; whether the user can insert (and update, for upserts) or make the table |
| PostgreSQL changes | `wal_level`, the user's right to replicate, the slot (its plugin, how far behind the server, whether another connection holds it) and the publication's tables |
| RabbitMQ | The queue's ready messages and consumers, or the sink's exchange |
| NATS JetStream | The stream's subjects and messages, and the source's consumer: messages not delivered and not acknowledged |
| HTTP source, stdout | Nothing to reach |

Other connectors say they have no check yet; their start reports what fails. A failed check
names what to fix: the password the server refused, the topic that does not exist, the
`wal_level` to set.

The run reads with development positions (a `<group>-dev-<user>` consumer group, see above),
from a build of the pipeline in `.mage/dev/<pipeline>/`, with the server's environment. The
engine needs the connectors the pipeline uses: the `mageml-engine` wheel has them all. It
stops with the server.

## Dead letters

With a dead-letter sink (a data exporter with `dead_letter: true`), a message a block fails on
goes there with its error instead of stopping the stream. The **Dead letters** tab reads a
Kafka or NATS JetStream dead-letter sink without moving anything (Kafka without a consumer
group; NATS with a consumer that acknowledges nothing and is deleted after the read): the
newest messages, newest first, each with its error, its position (partition and offset, or
stream sequence) and time, secret fields redacted as in samples.

- **Open as sample** saves them as a sample: Run on sample shows the failure again, and the
  fix can be checked on the very messages that failed.
- **Replay to** (the source's topic or subject) writes them back to the source's Kafka topic or NATS subject as they
  were received, once the block is fixed. It is a write to production, so you type its name
  to confirm. A NATS source subject with wildcards cannot be replayed to.

## Event time and late messages

A message often says when its event happened: an order's `created_at`, a reading's `at`.
With `event_time` on the source, an exported service and the local engine judge each
message by it:

```yaml
connector_type: kafka
topic: readings
consumer_group: readings
event_time:
  field: at              # a field of the message (a.b for a nested one); without it, the
                         # source's own timestamp
  format: epoch_s        # epoch_ms (the default), epoch_s or rfc3339
  lateness_seconds: 30   # how far behind the latest event an event may still arrive
  on_late: dead_letter   # or pass
```

Each partition has a watermark: the latest event time it has seen, less
`lateness_seconds`. A message older than its partition's watermark is late.

- With `on_late: dead_letter` (the default), late messages, and messages without an event
  time, leave the batch before the blocks and every sink and go to the dead-letter sink,
  with the reason: "event time 2026-10-21T10:00:05Z is before partition 0's watermark
  2026-10-21T10:00:10Z". The stream needs a dead-letter sink.
- With `on_late: pass` they stay in the stream and are counted.

An event time more than a day ahead of the clock counts as no event time: it does not move
the watermark, and with `on_late: dead_letter` its message goes to the dead-letter sink
saying so. One such message, typically a time in microseconds read as milliseconds,
moved the watermark thousands of years ahead, and every message after it was late.
`MAGE_STREAM_MAX_EVENT_AHEAD_MS` on the service sets the limit (86400000 by default). Set it
higher for a simulation or a replay whose times are ahead of the clock.

The Run tab counts late messages, `/v1/streams/<pipeline>` shows each partition's
watermark, and `/metrics` has `mage_service_stream_late_total` and
`mage_service_stream_watermark_seconds`. A watermark lives with its partition on the
instance that reads it, and starts again when a partition moves or the service restarts.
MageML's own streaming takes messages as they come and ignores `event_time`.

While a stream catches up with a backlog, its partitions advance at different speeds, and one
can be hours of event time ahead of another. No setting of the source limits that. It matters
when the stream writes to a topic with another key: a partition of that topic then mixes
messages hours apart, and a stream reading it finds many of them late. Before a long replay
through such a topic, raise `lateness_seconds` in the second stream, or compute the result
again from the table afterwards.

A watermark moves with its partition's messages, so a partition that goes quiet holds its
last windows, patterns and event-time timers until its next message. With `idle_seconds`,
a partition that has had no message for that long moves its event time on with the clock:

```yaml
event_time:
  field: at
  lateness_seconds: 30
  idle_seconds: 60       # quiet for 60 s: event time follows the clock from the last message
```

After 60 quiet seconds, the partition's latest event time is the one of its last message
plus the time since it arrived, and a message older than the watermark that gives is late.
The clock counts from the last message, or from the start after a restart. Results that
close this way depend on when messages arrive, not only on their event times, so a replay
of the same messages can close windows at other points. `idle_seconds` needs at-least-once
delivery: with exactly-once, a window closed by the clock has no source position to commit
with, and the service refuses it.

## Windows

A transformer written in YAML with `window:` aggregates the messages of a window of event
time, per key, without code. The engine computes it, and emits one message per key and
window when the partition's watermark passes the window's end:

```yaml
window:
  key: card_id          # optional: windows per value of this field
  type: tumbling        # tumbling, hopping or session
  size_seconds: 60      # tumbling and hopping
  slide_seconds: 10     # hopping: a new window every 10 seconds
  gap_seconds: 300      # session: a key's events closer than this are one window
  key_as: card_id       # optional: the result's field for the key (key by default)
  aggregate:
    payments: count
    total: {sum: amount}
    largest: {max: amount}
    smallest: {min: amount}
    mean: {avg: amount}
    shops: {distinct: shop_id}
```

```json
{"key": "c-17", "window_start": "2026-10-21T10:00:00.000Z",
 "window_end": "2026-10-21T10:01:00.000Z", "payments": 3, "total": 61.5, "shops": 2}
```

Event time comes from the source's `event_time` (above), or the source's timestamp. A window
closes once; a message for a window that already closed is counted late.

The windows are saved with the positions they hold: before the source commits a position,
each partition's open windows as of it are written to
`<data>/state/<pipeline>/<block>/`; after the first save, only the windows that changed or
closed, to a change log folded into the whole file as keyed state's is (below). A batch and
its commit cost the same with many open windows: under 1 ms and about 5 ms with a million
(800 ms and 2.7 s when each batch kept a copy of every window and each commit wrote them
all). Patterns are saved the same way, and so are exactly-once streams: each save is a
change file until its transaction commits, and a restart drops the change files of
transactions that did not commit. A restarted service resumes them from the same point,
and with Kafka or PostgreSQL changes it skips the messages its saved windows already hold.
The files are on the instance's data volume, so a partition that moves to another instance
starts its windows empty there, unless the service keeps state in an object store:
`MAGE_SERVICE_STATE_URL` (`s3://bucket/prefix`, `gs://`, `az://`, `file:///path`) puts
windows and keyed state there, `<prefix>/<service>/<pipeline>/<block>/`, and the instance
that gets a partition reads its state. Credentials come from the environment as for the
object storage sink (`AWS_ENDPOINT_URL` for MinIO and other S3-compatible stores). Windows
run on the engine, in exported services and in the Run tab, not in MageML's own streaming.

## Event patterns

A transformer written in YAML with `pattern:` finds a sequence of events per key within a
time limit, without code: "a small payment then a large one within ten minutes",
"three failed logins then a success", "a payment started and not completed". The engine
matches it over event time and emits one message per match:

```yaml
pattern:
  key: card_id                    # optional: matches per value of this field
  within_seconds: 600             # from the first step's event to the last step
  steps:
    - name: small
      where: {amount: {lt: 1}}
    - name: large
      where: {amount: {gt: 500}, currency: EUR}
  without: {type: card_reset}     # optional: drops the key's matches in progress
```

```json
{"key": "c-17", "pattern_start": "2026-10-21T10:00:00.000Z",
 "pattern_end": "2026-10-21T10:04:12.000Z",
 "small": {"card_id": "c-17", "amount": 0.5, "currency": "EUR"},
 "large": {"card_id": "c-17", "amount": 900, "currency": "EUR"}}
```

| Setting | Meaning |
| --- | --- |
| `where` | Tests of the event's fields (`a.b` for a nested one), all met. A value is equality; a mapping takes `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `in` (a list) and `exists` (true or false). Numbers compare by value, other text by its characters. Without `where`, every event meets the step |
| `times: 3` | The step takes three events; the result holds them in a list |
| `more: true` | With `times`, its least: the step takes every further event that meets it, until an event meets the next step instead (greedy). Not on the last step, unless an absent step follows |
| `times: 0` | The step is optional: at most one event, or any number with `more`. A match may pass it, or start at the step after it. Not on the last step, unless an absent step follows |
| `at_most: 5` | With `times` its least, the most events the step takes; the result holds them in a list. Not on the last step, unless an absent step follows |
| `absent: true` | On the last step: met when no event meets it until `within_seconds` after the first event |
| `without` (on a step) | Tests like `where`: an event that meets them after the step's events and before the next step's drops the match. Not on the last step |
| `key_as` | The result's field for the key (`key` by default) |

How events are matched:

- Other events may come between two steps.
- Every event that meets the first step starts a match of its own; the earliest match
  that ends is emitted, and the key's other matches in progress are dropped, so one
  occurrence gives one message.
- The limit is inclusive: a last step `within_seconds` after the first event still ends
  the match.
- Events are matched in event-time order. Each waits until its partition's watermark
  passes it, so set `lateness_seconds` on the source for messages that arrive out of
  order. A message older than the watermark matching has reached is counted late.

An absent last step finds what did not happen:

```yaml
pattern:
  key: payment_id
  within_seconds: 600
  steps:
    - name: started
      where: {status: started}
    - name: completed
      where: {status: completed}
      absent: true
```

The match is emitted when the watermark passes ten minutes after `started`, with
`completed` as null and `pattern_end` at that deadline. The watermark moves with the
partition's messages, so a partition that receives nothing emits nothing until its next
message, unless the source's `event_time` sets
[`idle_seconds`](#event-time-and-late-messages).

A step's own `without` limits the gap after it. Here a payment cancelled before it
completed is not found:

```yaml
pattern:
  key: payment_id
  within_seconds: 600
  steps:
    - name: started
      where: {status: started}
      without: {status: cancelled}   # between started and completed only
    - name: completed
      where: {status: completed}
      absent: true
```

The pattern's own `without` drops a key's matches in progress at any step.

`measures` names the result's fields in place of the steps' events, so a match is a small
message of what it found:

```yaml
pattern:
  key: card_id
  key_as: card_id
  within_seconds: 600
  steps:
    - name: small
      where: {amount: {lt: 1}}
      times: 3
    - name: large
      where: {amount: {gt: 500}}
  measures:
    first_small_at: {first: small.created_at}
    small_total: {sum: small.amount}
    large_amount: {last: large.amount}
    matched_at: pattern_end
```

```json
{"card_id": "c-17", "first_small_at": "2026-10-21T10:00:00Z", "small_total": 1.5,
 "large_amount": 900, "matched_at": "2026-10-21T10:04:12.000Z"}
```

A measure is `pattern_start`, `pattern_end`, or `first`, `last`, `sum`, `min`, `max`,
`avg` or `count` of `step.field`; `{count: small}` counts the step's events. Sums and
averages read numbers as [windows](#windows) do. With measures, a result holds the key and
the measures only.

A key keeps at most 1,000 matches in progress; past that the oldest is dropped. The
matches are saved with the positions they hold and come back after a restart, as
[windows](#windows) are, exactly-once delivery included. Patterns run on the engine, in
exported services and in the Run tab, not in MageML's own streaming or on Spark.

## SQL blocks

A SQL transformer runs a query on each batch of messages. The batch is the table `messages`
(`{{ df_1 }}` also names it), a row per message and a column per field; each row the query
returns is a message:

```sql
SELECT card, amount * 1.1 AS amount_usd, upper(country) AS country
FROM messages CROSS JOIN broadcast
WHERE amount > fraud_threshold
```

The stream's [broadcast values](#broadcast-values) are the one-row table `broadcast`, so a
threshold changes without editing the query. In an exported service the query runs in the
engine on Polars SQL, with no Python; a stream whose transformers are all SQL starts no
Python worker. In the editor, **Execute pipeline** and sample runs run the same query with
Polars, reading the batch the same way.

| Works | Not in SQL blocks |
| --- | --- |
| `SELECT`, `WHERE`, expressions and functions, `CASE`, `GROUP BY` within a batch, `ORDER BY`, `UNION`, `CROSS JOIN broadcast` | Scalar subqueries in comparisons (`> (SELECT ...)`): use `CROSS JOIN broadcast` |
| One upstream block (`messages`), and [history tables](#temporal-joins-in-sql) with `FOR SYSTEM_TIME AS OF` | Other tables and `{{ df_2 }}`: enrich with a [lookup](#lookups) first |
| Each batch on its own, [a window](#windowed-sql), or [a pattern](#patterns-in-sql) | Other state across batches: use [keyed state](#keyed-state) |

### Windowed SQL

A query that groups by a window of event time is a [window](#windows): the engine keeps its
windows across batches and emits one message per key and window when the watermark passes
its end, as a YAML window does.

```sql
SELECT card_id, count(*) AS payments, sum(amount) AS total, count(DISTINCT shop_id) AS shops
FROM messages
GROUP BY card_id, TUMBLE(INTERVAL '1 minute')
```

```json
{"card_id": "c-17", "window_start": "2026-10-21T10:00:00.000Z",
 "window_end": "2026-10-21T10:01:00.000Z", "payments": 3, "total": 61.5, "shops": 2}
```

| In the query | Means |
| --- | --- |
| `TUMBLE(INTERVAL '1 minute')` | Windows of a minute, one after another |
| `HOP(INTERVAL '1 minute', INTERVAL '10 seconds')` | Windows of a minute, a new one every 10 seconds |
| `SESSION(INTERVAL '5 minutes')` | A key's messages closer than 5 minutes are one window |
| One more `GROUP BY` field | Windows per value of it; its name (or alias) is the result's field |
| `count(*)`, `count(DISTINCT f)`, `sum`, `min`, `max`, `avg` of a field | The aggregates, each named with `AS` |

A window aggregates every message that reaches it: a windowed query has no `WHERE` or join;
filter in a SQL block before it. Windowed queries run where windows run, in exported
services and the Run tab.

Columns follow the batch, in the order fields first appear: a field that no message of a
batch has is not a column of that batch, and a query that names it fails the batch. To
have a column in every batch, declare it in the block's configuration (its settings, or
`metadata.yaml`), with `text`, `integer`, `float`, `boolean` or `json`:

```yaml
configuration:
  columns:
    amount: float
    card: text
```

A declared column is in every batch, of its type: null where a message has none, or one
that does not fit the type, such as `"x"` for a float. A column
is Boolean, a 64-bit integer, a float or text by its values; a field with mixed types, an
object or an array is its JSON text. A message that is not a JSON object fails on its own,
to the dead-letter sink when the stream has one.

### Patterns in SQL

A `MATCH_RECOGNIZE` query is an [event pattern](#event-patterns): the engine compiles it to
the pattern's steps and matches it over event time, as a YAML pattern.

```sql
SELECT * FROM messages MATCH_RECOGNIZE (
  PARTITION BY card_id
  ORDER BY created_at
  MEASURES FIRST(S.created_at) AS first_small_at, SUM(S.amount) AS small_total,
           L.amount AS large_amount, MATCH_ROWTIME() AS matched_at
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (S{3} L) WITHIN INTERVAL '10' MINUTE
  DEFINE S AS amount < 1, L AS amount > 500
)
```

The result is the one in [measures](#event-patterns) above: the `PARTITION BY` field and the
measures.

| In the query | Means |
| --- | --- |
| `PARTITION BY card_id` | Matches per value of the field (at most one); without it, over all messages |
| `ORDER BY created_at` | The source's `event_time` field, ascending: events are matched in event-time order |
| `PATTERN (S{3} L)` | The steps in order, each once or `{n}` times; other messages may come between them |
| `PATTERN (S+ L)`, `(S{3,} L)` | `S` one or more times, or three or more: every small payment until the large one. Not on the last variable |
| `PATTERN (A B* C)`, `(A B? C)` | `B` any number of times, or at most once (`{0,1}` too); a match may have none. Not on the last variable |
| `PATTERN (A B{2,4} C)` | `B` two to four times, the most it can |
| `WITHIN INTERVAL '10' MINUTE` | From the first step's event to the last step; required |
| `DEFINE S AS amount < 1 AND shop IN ('a', 'b')` | Tests joined by `AND`: `=`, `<>`, `<`, `<=`, `>`, `>=` with a value, `IN` (values), `IS NULL`, `IS NOT NULL`. A variable without a definition meets every message |
| `L.amount`, `FIRST(S.amount)`, `LAST`, `SUM`, `MIN`, `MAX`, `AVG`, `COUNT(S.*)`, `COUNT(S.f)`, `MATCH_ROWTIME()` | The measures, each named with `AS`; `L.amount` is the last `L` event's |

Not built, and refused at export with the reason: a last variable with `+`, `*`, `?` or
`{n,m}`, alternatives and groups in `PATTERN`, `OR` and tests that compare two
messages in `DEFINE`, `ALL ROWS PER MATCH`, and skips other than `SKIP PAST LAST ROW`. For
an absent last step or a step's `without`, write the pattern in YAML. Pattern queries run
where patterns run, in exported services and the Run tab.

## Lookups

A transformer written in YAML with `lookup:` adds to each message the row of a PostgreSQL
table that matches one of its fields, without code: products to orders, customers to
events. The engine asks once per batch for the keys its cache does not hold, and keeps the
rows for `cache_seconds`.

```yaml
lookup:
  connection:
    host: "{{ env_var('PG_HOST') }}"
    database: shop
    username: reader
    password: "{{ env_var('PG_PASSWORD') }}"
  query: SELECT id, name, category, price FROM products WHERE id::text = ANY($1)
  key: product_id         # the message field whose value is looked up
  match: id               # the column of the query's rows that holds the key
  into: product           # optional: the field the row goes into
  cache_seconds: 300      # how long a row, or its absence, is kept; 0 asks every batch
  cache_rows: 100000      # the most keys kept
  missing: keep           # keep (into is null), drop, or dead_letter
```

```json
{"order": 7, "product_id": 1, "product": {"id": 1, "name": "tea", "category": "drinks",
 "price": 12345678901234567890.0123456789}}
```

- `$1` is the batch's keys as a text array: compare with `column::text = ANY($1)`, or cast
  it, `id = ANY($1::bigint[])`, so PostgreSQL can use an index.
- Rows keep PostgreSQL's values: numbers with every digit, timestamps as ISO text, JSON as
  it is. The message's own fields keep theirs too.
- Without `into`, the row's columns are added to the message; a field the message has keeps
  its value.
- A key the table has no row for is cached as well, so it is not asked for again until it
  expires.
- When the database cannot be reached, the batch waits and the query is retried (from half
  a second up to 30 seconds apart, each attempt in the log), as sinks are retried: messages
  never go to dead letters because the database is down. A query PostgreSQL refuses, such as
  one with a column that does not exist, fails the batch as a block error.
- `missing: dead_letter` needs a dead-letter sink, and the export says so when the stream
  has none.

Lookups run on the engine, in exported services and in the Run tab, as windows do.

### Temporal joins

An order should get the product's price when it was ordered, not today's. A lookup of a
history table does that: `as_of` names the message's time, and each message gets the
version of its key that was valid then.

The history comes from a stream of the table's changes into a PostgreSQL sink with
`history` (see [stream services](../../production/stream-services.md#postgresql)):

```yaml
# Pipeline 1: products' changes, read by change capture, kept as versions.
connector_type: postgres
host: "{{ env_var('PG_HOST') }}"
database: shop
username: writer
password: "{{ env_var('PG_PASSWORD') }}"
table: products_history
history:
  key: [id]
  time: _mage_commit_time
```

```yaml
# Pipeline 2: orders, each with its product as of its time.
lookup:
  connection: {host: "{{ env_var('PG_HOST') }}", database: shop, username: reader,
               password: "{{ env_var('PG_PASSWORD') }}"}
  history: products_history
  key: product_id
  match: id
  as_of: ordered_at       # ISO 8601 text or Unix milliseconds
  into: product
  max_wait_seconds: 30    # how long a batch waits for the history to reach its times
```

| ordered_at | product's version | price |
| --- | --- | --- |
| 2026-11-02 | valid 11-01 to 11-03 | 10 |
| 2026-11-04 | valid from 11-03 | 12 |
| 2026-10-01 | none yet | `null` |

- Each batch is one query: the keys and times joined on the key and each version's
  `valid_from` and `valid_to`. A deleted key has no version after its delete.
- Before it reads, a batch waits until the history is through its latest time (the history
  keeps how far it is), so an order never joins a version that a change not yet written
  would have ended. After `max_wait_seconds` it joins what there is, and the log says so.
- A history written from PostgreSQL changes (timed by `_mage_commit_time`) stays current
  when its table does not change: once the change stream has read everything and its sinks
  wrote it, the history is through the source server's clock, less a second. A lookup after
  that does not wait for a change that is not coming.
- Without `as_of`, a history lookup reads each key's current version, cached as a query's.
- The sink cleans column names as Mage's exports do, so a reserved word gets a `_` before
  it (`name` is kept as `_name`) unless the sink sets `allow_reserved_words: true`.

### Temporal joins in SQL

A SQL block joins a history table with `FOR SYSTEM_TIME AS OF`, as in Flink SQL. The export
compiles it to the same history lookup, so the batch waits for the history in the same way:

```sql
SELECT o.order_id, o.amount, p.price, p.title AS product
FROM {{ df_1 }} AS o
LEFT JOIN shop.products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p
  ON o.product_id = p.id
```

The connection is the PostgreSQL profile picked in the block's header (its
`data_provider_profile`, or `default`) from io_config.yaml, with `env_var()` kept for the
service to fill in:

```yaml
history_db:
  POSTGRES_HOST: "{{ env_var('PG_HOST') }}"
  POSTGRES_DBNAME: shop
  POSTGRES_USER: reader
  POSTGRES_PASSWORD: "{{ env_var('PG_PASSWORD') }}"
```

| SQL | What it does |
| --- | --- |
| `JOIN h FOR SYSTEM_TIME AS OF o.ordered_at AS p` | Each message with its key's version at its time; one without a version is dropped |
| `LEFT JOIN ...` | Messages without a version go on, with the history's columns null |
| `AS OF PROCTIME()` | Each key's current version, cached as a lookup's; on a table that is not a history (no `valid_to` column), its current row |
| `ON o.product_id = p.id` | The key: one field of the messages equal to one column of the history |
| `ON o.product_id = p.id AND p.region = 'EU'` | Tests of the history's own columns, with `AND`: a version that fails them is no match (`LEFT JOIN` keeps the message with nulls) |
| Several joins, `CROSS JOIN broadcast`, `WHERE`, `SELECT *` | As in any SQL block |

- The joined table has every column of the history (`valid_from`, `valid_to` and
  `_mage_deleted` too), even in a batch where no message has a version.
- A lookup join of any PostgreSQL table, such as products by id, is `JOIN shop.products
  FOR SYSTEM_TIME AS OF PROCTIME() AS p ON o.product_id = p.id`. `AS OF` a message's time
  on such a table fails at the first batch, naming the table: times are read in a history.
- Not built, refused at export with the reason: `RIGHT` and `FULL` joins, `ON` tests of the
  messages' columns (test them in `WHERE`), `AS OF` a constant or a column of the history,
  and `FOR SYSTEM_TIME BETWEEN` or `FROM ... TO`.
- A query that names a column the history does not have fails, and the error lists the
  history's columns.
- Temporal joins run in exported services, the Run tab, a block's sample run and MageML's
  own streaming, with the same queries. A sample run joins the versions the history has
  when it runs; the others wait up to 30 seconds for the history to reach a batch's times.

## Keyed state

A stream block in Python, Rust or R can keep a value per key between batches: a count per
card, the last reading of a device, a running feature. Name the field of the source's
messages that keys it in the block's configuration (`state_key: card` in the pipeline's
`metadata.yaml`; a dotted path such as `card.id` reaches into objects).

A Python block gets `state` in its keyword arguments:

```python
@transformer
def velocity(messages, *args, **kwargs):
    state = kwargs['state']
    out = []
    for m in messages:
        state[m['card']] = state.get(m['card'], 0) + 1
        out.append(dict(m, payments_today=state[m['card']]))
    return out
```

A Rust block takes `State` after its messages; `key_of` reads a message's key as the
engine does:

```rust
use mage::prelude::*;

fn transform(messages: Vec<Value>, state: State) -> Result<Vec<Value>> {
    messages
        .into_iter()
        .map(|mut m| {
            let key = state.key_of(&m);
            let seen = state.get::<u64>(&key)?.unwrap_or(0) + 1;
            state.set(&key, seen)?;
            m["payments_today"] = json!(seen);
            Ok(m)
        })
        .collect()
}
```

An R block calls `state_get()`, `state_set()`, `state_remove()` and `state_keys()`:

```r
#* @transformer
velocity <- function(messages, ...) {
  messages$payments_today <- vapply(messages$card, function(card) {
    seen <- state_get(card, default = 0) + 1
    state_set(card, seen)
    seen
  }, numeric(1))
  messages
}
```

- The state holds the values of the keys of the batch's messages; set, change or delete
  them. Keys are text (a number's key is its JSON text, such as `7`) and values are JSON. In
  Python, `state[7]` and `state['7']` are the same key.
- Messages without the field, or with a null in it, share the key `null` within their
  partition. If that is not what you want, leave them out in a block before this one, or
  raise an error for them.
- Give each key a small value. For more than a few numbers per key, text costs less than an
  object: `state[key] = orjson.dumps(profile).decode()`, read back with `orjson.loads`. A
  stream with 1 kB per key ran at 23,450 messages a second in 481 MB that way, against
  15,230 in 790 MB with the object itself.
- A message that fails on its own (and goes to the dead-letter sink) leaves the state as it
  was.
- In services and the Run tab, the engine keeps the state and saves it with the positions
  it reflects, as windows are; it comes back after a restart, and with Kafka or PostgreSQL
  changes the messages it already holds are not run again. A block sends back only the
  keys it changed.
- After a partition's first save, a save writes only the changed keys, to a change log
  next to the state (`partition-<n>.changes/`); the whole state is written again when the log reaches half
  its size or 256 files. A commit costs the same with many keys: about 5 ms for a 100-key
  batch with 10,000 or 1,000,000 keys (it was 105 ms at a million when each save wrote
  everything). With exactly-once delivery too (5 ms, against 0.9 to 4 s when each save wrote
  the whole state with the committed one). State grows
  with its keys: delete a key, or set a timer that deletes it, when it is no longer needed.
- In the editor, a sample run starts from empty state, and **Execute pipeline** keeps the
  state in memory for the run, without saving it.

### Timers

A block with `state_key` can also set a timer per key: a time in milliseconds when
something should happen if nothing else did, such as an alert when a device goes silent.
Timers follow event time when the source has `event_time` (above), else the time batches
arrive.
When a batch moves its partition's watermark to a timer or past it, the block runs once
with that key among the fired ones and no messages, before the batch's messages; the timer
is removed unless the block sets it again.

```python
@transformer
def watch(messages, *args, **kwargs):
    state, timers = kwargs['state'], kwargs['timers']
    # Keys whose timer fired: no reading for 60 s of event time.
    out = [dict(device=key, silent_since=state[key]) for key in kwargs['fired']]
    for m in messages:
        state[m['device']] = m['at']
        timers[m['device']] = m['at'] + 60_000
        out.append(m)
    return out
```

| | Python | Rust | R |
| --- | --- | --- | --- |
| Set or move a key's timer | `timers[key] = at` | `timers.set(&key, at)?` | `timer_set(key, at)` |
| Read, remove | `timers.get(key)`, `del timers[key]` | `timers.get(&key)`, `timers.remove(&key)` | `timer_get(key)`, `timer_remove(key)` |
| Keys that fired, with their times | `kwargs['fired']` | `timers.fired()` | `timers_fired()` |
| The time timers follow | `kwargs['watermark']` | `timers.watermark()` | `watermark()` |

A Rust block takes `Timers` after its messages, next to `State`. Timers are saved with the
state and its positions, so one that was due before a restart fires after it, and one that
fired does not fire again. In an exported service, a stream without `time` (timers by the
clock) fires a due timer within about a second also while its partition receives nothing,
so a device that goes silent is reported without waiting for another message. With
`event_time`, a timer fires when messages move the partition's watermark past it. In the editor,
**Execute pipeline** fires timers with the next batch, by the clock.

### Read the state over the API

A service serves a block's state by key, so the features a stream computes (a card's
payments today, a device's last reading) are read online by other services, with the
service's read token:

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "$SERVICE/v1/streams/payments/state/velocity?key=c-17"
```

```json
{"pipeline": "payments", "block": "velocity", "key": "c-17", "partition": 0,
 "value": 3, "timer": null}
```

The answer holds the key's current value and timer, batches not yet committed included.
An unknown key is a 404. Without `key`, the answer lists the keys and timers of each
partition. Each instance holds the partitions it reads: with several instances, a key is
on the instance that reads its partition.

## Broadcast values

Broadcast values are named JSON values that every block and every instance of a stream
reads: a fraud threshold, a set of rules, a feature flag, the model version to score with.
They change while the stream runs, through the service API, without a restart or a new
export:

```bash
curl -X PUT -H "Authorization: Bearer $TOKEN" \
  "$SERVICE/v1/streams/payments/broadcast/fraud_threshold" \
  -d '{"value": 0.92, "by": "ana", "reason": "fewer false alerts"}'
```

A Python block reads them from `kwargs['broadcast']`, a read-only mapping:

```python
@transformer
def flag(messages, *args, **kwargs):
    threshold = kwargs['broadcast'].get('fraud_threshold', 0.9)
    return [m for m in messages if m['score'] > threshold]
```

A Rust block takes `Broadcast` after its messages (`broadcast.get_or("fraud_threshold",
0.9)?`, `broadcast.version("fraud_threshold")`), and an R block calls
`broadcast_get("fraud_threshold", default = 0.9)`.

| Guarantee | How |
| --- | --- |
| A batch never mixes versions | Each batch runs with the values it started with, in every block and language; a value set during a batch applies from the next |
| Every instance switches | With `MAGE_SERVICE_STATE_URL` (a shared store), each instance reads the values every second |
| A restart keeps them | They are kept with the stream's state, `broadcast/` in its folder or store prefix |
| Every change is kept | `GET .../broadcast/{name}/history` lists every version: value, time, `by` and `reason` |
| An output names its values | With tracing on, each batch's span has `mage.broadcast`, such as `fraud_threshold@3` |

`GET /v1/streams/{pipeline}/broadcast` lists the current values and versions with the read
token; `PUT` and `DELETE` need the service token. Names are lowercase letters, digits, `_`
and `-`. A value is at most 1 MB, and so are all of a stream's values together, as they go
with each batch to the blocks. A savepoint does not keep them: rolling a stream back to a
savepoint keeps the current values. In the editor, **Execute pipeline** gives Python blocks
the run's variable `broadcast` as their values, or none.

## Run pipeline in production
Create the trigger in [triggers page](../../design/data-pipeline-management.md#create-trigger) to run streaming pipelines in production.

A triggered run runs the pipeline on the local engine, as an exported service and the
**Run** tab do: the run exports the pipeline into `.mage/triggers/<pipeline>/<slot>/` and
starts `mage-service serve` there. The engine's log lines are the run's log. Its positions
stay in that folder across runs; sources that keep positions on the server (Kafka consumer
groups, NATS durable consumers, PostgreSQL slots, queues) continue where the run before
stopped, also one that ran on Python. Stopping the run stops the engine, also when the
run's process is killed.

Sinks the engine has no connector for (BigQuery, Snowflake, Redshift, DuckDB, Trino,
Oracle, and sinks written in Python) run there as MageML's own sink classes, and
sources written in Python as MageML runs them, each in a Python worker of its own. A
pipeline the engine cannot run (a Pulsar source, Protobuf messages)
runs on MageML's Python executor, and the run's log says why. `MAGE_STREAM_RUNTIME` on the
server changes that: `auto` (the default), `engine` (fail such runs instead), or `python`
(every triggered run on Python, as before).

### Executor count
If you want to run multiple executors at the same time to scale the streaming pipeline execution, you can set the `executor_count` variable
in the pipeline's metadata.yaml file. On the engine each run takes a slot of its own
(`.mage/triggers/<pipeline>/0`, `1`, ...), with its own export and positions; Kafka spreads
the topic's partitions over the runs' engines. Here is an example:
```yaml
blocks:
- ...
- ...
executor_count: 10
name: test_streaming_pipeline
type: streaming
uuid: test_streaming_pipeline
```

### Executor type
When running MageML on a Kubernetes cluster, you can also configure streaming pipeline to be run on separate k8s pods by setting `executor_type`
field in the pipeline's metadata.yaml to `k8s`.

Example config:
```yaml
blocks:
- ...
- ...
executor_type: k8s
name: test_streaming_pipeline
type: streaming
uuid: test_streaming_pipeline
```

## Contributing guide

Follow this [doc](../../contributing/backend/streaming/sources-and-destinations.md) to add a new source or destination (sink) to MageML streaming pipelines.
