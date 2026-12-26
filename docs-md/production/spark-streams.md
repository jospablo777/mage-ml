# Streams on Spark

*Run a streaming pipeline on Spark Structured Streaming over Spark Connect, with the same blocks the stream engine runs.*

A streaming pipeline runs on MageML's stream engine by default, one small service per
pipeline. Teams that run Spark can run the same pipeline on Spark Structured Streaming
instead, over [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html).
The pipeline does not change: its Python blocks run through the engine's own worker code,
inside Spark's `mapInArrow`, so a block gives the same messages on both.

```bash
uv run --with "pyspark[connect]==4.1.4" mage spark-stream . orders_clean \
  --remote sc://spark.example.com:15002 \
  --checkpoint s3a://lake/checkpoints/orders_clean \
  --env KAFKA_BOOTSTRAP=kafka.internal:9092
```

`uv run --with` brings PySpark for this command only (the `spark-connect` extra installs it
for good); use the version of the server's Spark, here 4.1. Keep it out of the Mage server's own environment: there PySpark turns on Mage's
Spark pages, which start a local Spark when opened. The smaller `pyspark-client` package
works for the command, but MLflow and Great Expectations fail next to it, as they look for a
local Spark when they find `pyspark`.

The command starts the query on the server and prints its progress every 10 seconds
(`batch 12: 500 rows in, 410/s arriving, 2,300/s processed, 450 rows out`). Ctrl-C stops
it; the next run continues from the checkpoint. A block that fails stops the query with the
block's name and reason.

## Run it without MageML

`mage export spark-stream` writes a folder that runs the stream from a container of its own:
the plan (`plan.json`, whose settings keep their `env_var` and secret references), the
runner that starts and watches the query, the engine's worker code and a Dockerfile. It
needs `pyspark-client` and `pyarrow`, nothing of MageML.

```bash
mage export spark-stream . orders_clean ./orders_clean_spark
docker build -t orders-clean-spark ./orders_clean_spark
docker run -d \
  -e MAGE_SPARK_REMOTE=sc://spark.example.com:15002 \
  -e MAGE_SPARK_CHECKPOINT=s3a://lake/checkpoints/orders_clean \
  -e KAFKA_BOOTSTRAP=kafka.internal:9092 \
  orders-clean-spark
```

It writes the query's progress every `MAGE_SPARK_PROGRESS_SECONDS` (10). SIGTERM stops the
query, and the next start continues from the checkpoint; Spark stops an older run of the
same checkpoint when a new one starts, so a restarted container never leaves two. A query
that fails ends the container with exit code 1 and the reason, for the orchestrator to
restart it. Its `README.md` lists the variables to set.

## Deploy it as a service

A [service](pipeline-services.md) with `engine: spark` runs one streaming pipeline
on Spark, deployed like any service to Docker, Kubernetes or IBM Code Engine:

```yaml
name: orders-spark
pipelines: [orders_clean]
engine: spark
```

```yaml
target: kubernetes
variables:
  MAGE_SPARK_REMOTE: sc://spark.example.com:15002
  MAGE_SPARK_CHECKPOINT: s3a://lake/checkpoints/orders_clean
  KAFKA_BOOTSTRAP: kafka.internal:9092
```

```bash
mage service deploy orders-spark --env prod
```

- `mage service check` refuses what Spark cannot run, as `mage spark-stream --check` does;
  `mage service build` writes the Spark stream export and the lock.
- The deployed container is the runner: it starts the query on the Spark Connect server
  and watches it. Its `/healthz` answers 200 while the query runs and 503 when it stopped,
  so the deploy waits for it and rolls back to the previous image when it does not come up.
- A deploy needs `MAGE_SPARK_REMOTE` and `MAGE_SPARK_CHECKPOINT` in the environment. The
  checkpoint holds the stream's positions and state, so a new image continues where the
  previous one stopped; no savepoint is taken.
- A local Docker environment can join a Compose project's network (`network:
  lake_default`) to reach Spark Connect and Kafka by their service names.
- `mage service run orders-spark --env dev` runs the stream from this machine on the
  environment's Spark, with its variables, as `mage spark-stream` does.

## What runs on Spark

| Pipeline | On Spark |
| --- | --- |
| Kafka source: `bootstrap_server`, `topic` or `topics`, `auto_offset_reset`, `security_protocol`, `sasl_config` (PLAIN, SCRAM) | `readStream.format("kafka")` with `kafka.bootstrap.servers`, `subscribe`, `startingOffsets`, `kafka.security.protocol`, `kafka.sasl.*` |
| `batch_size` | `maxOffsetsPerTrigger` |
| `timeout_ms` | the trigger interval |
| Python stream transformers: the message list or a DataFrame, pipeline variables | `mapInArrow`, by the engine's worker code |
| Kafka sinks: `bootstrap_server`, `topic`, `security_protocol`, `sasl_config` | one: `writeStream.format("kafka")`; several: `foreachBatch`, each sink its block's messages |
| [Keyed state](#keyed-state) (`state_key`), with timers | `transformWithState`: the messages grouped by the key, each key's state and timers in Spark's state store |
| [Iceberg and Delta sinks](#tables): the engine's settings but `storage_options` and `expire_snapshots` | `foreachBatch`: a missing table created from the first messages, then each batch appended once |
| A Kafka sink with `dead_letter: true` | the messages a block fails on, as they came, with `mage-error` and `mage-stream` headers; the stream does not stop after 100 in a row, as the engine does |
| The source's position, committed after the sinks | Spark's checkpoint, written after the sink |
| A [window block](../guides/streaming/introduction.md#windows) as the last block: tumbling, hopping or session, its key and aggregates | `withWatermark` and `groupBy(window(...))` or `session_window`, written as the engine writes a closed window |

`mage spark-stream --check` says whether a pipeline can run, without starting it. A pipeline
with anything else is refused with the list: other sources and sinks, exactly-once
delivery with Kafka sinks or dead letters, a Kafka sink's `key`, `stop_after_refused`, keyed state next to a window that reads the
source or keyed by different fields, SQL, lookup, Rust and R stream blocks, and event time without a
window or keyed state. Those run on the engine. Broadcast values are set through the stream service's
API, which Spark does not have: blocks read an empty `kwargs['broadcast']`.

## Windows

A window block runs as Spark's own aggregation over the same event time (the source's
`event_time`, or the Kafka timestamp), with the engine's aggregates and results: the key
(or `key_as`), `window_start` and `window_end` in UTC, then each aggregate, nulls kept.
`count` counts every event, `sum` is 0.0 without numbers, `min`, `max` and `avg` are null
without them, and a number may be text.

```json
{"key":"a","window_start":"2026-11-28T10:00:00.000Z","window_end":"2026-11-28T10:00:10.000Z","payments":3,"total":30.0}
```

On Spark a window is the last block, with every sink after it and Python blocks before it
(they need `event_time` with a `field`: the Kafka timestamp does not pass through them).
Late messages need `on_late: pass`: dead letters for late messages run on the engine only.
What differs, which `--check` and the start print:

| | Engine | Spark |
| --- | --- | --- |
| Watermark | one per Kafka partition | one for the query: with partitions far apart in time, Spark drops as late events the engine would count |
| When it moves | with each message | at the end of each batch: an event late by less than a batch still counts, and a result is written one batch later |
| A result's Kafka timestamp | the window's end | when it is written |
| Late events | counted in the stream's numbers | in the query's progress, `numRowsDroppedByWatermark` |
| `distinct` | `1` and `"1"` apart | by text: `1` and `"1"` once |

## Keyed state

A Python block with `state_key` runs as on the engine, with `kwargs['state']`,
`kwargs['timers']`, `kwargs['fired']` and `kwargs['watermark']` (see [keyed
state](../guides/streaming/introduction.md#keyed-state)). On Spark the stream groups the
source's messages by the key (`transformWithState`):

- Per key, the blocks run on the key's messages in their partition and offset order, with
  the key's state. The blocks see one key's messages at a time, where the engine gives
  them a batch's messages of every key; a block that only keeps state per key gives the
  same results.
- Each block's value and timer of a key are in Spark's state store (RocksDB, which the
  command sets for the query) and saved with the checkpoint, so a restart continues them.
- Timers follow the stream's event time when it has one (`event_time`), as on the engine:
  a timer fires when the watermark (the latest event time less `lateness_seconds`) passes
  it, and `kwargs['watermark']` is that watermark. Spark keeps one watermark for the query
  where the engine keeps one per partition, and moves it at the end of each batch; late
  messages are dropped (`on_late: pass`). Without event time, timers follow the time
  batches arrive. When one fires, the blocks run with its key in `fired` and no messages,
  and it is removed unless the block sets it again.
- A window after the blocks with keyed state reads their output: each output message's
  event time (the `event_time` field) goes with it, and Spark passes the watermark on to
  the window (`transformWithState` with an event-time column), so the window closes as it
  does after other blocks.
- Every block with keyed state names the same field; keyed state next to a window that
  reads the source, and `checkpoint`, run on the engine only.

## Tables

An `iceberg` or `delta` sink takes the settings it takes on the engine
([Iceberg](stream-services.md#apache-iceberg), [Delta Lake](stream-services.md#delta-lake)),
and Spark writes the table:

- Iceberg goes through the sink's REST catalog, which the command registers in the query's
  session (`spark.sql.catalog.mageml_<sink>.*` from `catalog`). Delta tables are paths;
  `s3://` is read as `s3a://`.
- Storage credentials are the Spark server's own (`fs.s3a.*` for Delta, the catalog's or
  `s3.*` for Iceberg): `storage_options` is refused. Expire Iceberg snapshots with the
  catalog's maintenance or `CALL system.expire_snapshots`.
- With `create_table`, a missing table is created from the first batch's messages, with the
  engine's rules: integers `BIGINT`, other numbers `DOUBLE`, booleans, the rest `STRING`,
  `columns` over any of them; `partition_by` as on the engine (`day(ts)` is `days(ts)`).
- Messages are read into the table's columns as on the engine: fields the table does not
  have are left out, a list or object in a text column is its JSON text, and a value that
  does not fit stops the query.
- Each batch lands once. Its commit names the query (Spark's id for it, in the checkpoint)
  and the batch: Iceberg in the snapshot property `mageml.batch`, Delta as `txnAppId` and
  `txnVersion`. A batch run again after a failure is skipped when its commit landed. With
  table sinks only, `delivery: exactly_once` holds on Spark too.

## Positions

Spark keeps the stream's positions in its checkpoint, never in the consumer group. A first
run starts where `auto_offset_reset` says (`earliest` or `latest`), whatever the group
committed on the engine. The checkpoint must be durable (object storage, HDFS): a lost
checkpoint starts the stream over. Delivery is at least once, as on the engine: a batch
that fails is read again.

## The Spark server

- Spark 4 with Spark Connect, and the Kafka connector
  (`org.apache.spark:spark-sql-kafka-0-10_2.13`) in its jars or `--packages`. Use the
  PySpark of the server's Spark version (`pyspark[connect]==4.1.4` for Spark 4.1).
- For Iceberg sinks, Iceberg's runtime for the server's Spark
  (`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13`) and, for S3, `iceberg-aws-bundle`.
  For Delta sinks, Delta (`io.delta:delta-spark_4.1_2.13`) with its extension and catalog
  in the server's settings: `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
  and `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`.
  Spark 4.1 is the newest that both support (Iceberg 1.12, Delta 4.4); MageML's tests run
  on it.
- Its Python workers run your Python's minor version (Spark refuses a Python UDF
  otherwise) with `pyarrow`, and the packages your blocks import. The command checks the
  version and pyarrow when it starts the query.
- With tables, several sinks or a dead-letter sink, a `foreachBatch` function writes them; it runs
  in a Python worker that is itself a Spark Connect client, so the workers also need
  `pyspark-client`'s libraries (`grpcio`, `grpcio-status`, `googleapis-common-protos`,
  `protobuf`, `zstandard`).
- Settings that read variables (`{{ env_var('KAFKA_BOOTSTRAP') }}`, secrets) are filled in
  from the environment of the command, and `--env` sets or overrides them: the addresses
  Spark reaches can differ from yours.
