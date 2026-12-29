# Stream services

*Streaming pipelines exported as services: the connectors they run, what each one guarantees, message shapes, throughput and every connector's settings.*

A streaming pipeline [exports](export-a-service.md) like any other. The service
runs it from its start, with no trigger: it reads its source without end, runs the
transformers on each batch, and moves the source's position on only once every sink took
the batch. The engine is written in Rust; blocks run in Python, Rust or R. The same
pipeline can also run on [Spark Structured Streaming](spark-streams.md).

## What runs

| Part | What services run |
| --- | --- |
| Source | Kafka, Azure Event Hubs, webhooks, RabbitMQ, NATS JetStream, IBM MQ, ActiveMQ, Amazon SQS, Google Cloud Pub/Sub, Amazon Kinesis, MongoDB change streams, PostgreSQL changes (logical replication), MySQL changes (binary log), InfluxDB, files, sources written in Python ([Python sources](#python-sources-and-sinks)) |
| Transformers | Python, [Rust](../guides/blocks/rust-blocks.md#stream-transformers) or [R](../guides/blocks/r-blocks.md#stream-transformers), mixed in one chain |
| Sinks | Kafka, NATS JetStream, RabbitMQ, IBM MQ, ActiveMQ, Google Cloud Pub/Sub, Amazon Kinesis, MongoDB, PostgreSQL, MySQL, SQL Server, ClickHouse, Elasticsearch, OpenSearch, InfluxDB, Apache Iceberg, Delta Lake (Azure Data Lake included), object storage (S3, GCS, Azure, disk), HTTP, Feast, Amplitude; BigQuery, Snowflake, Redshift, DuckDB, Trino, Oracle and sinks written in Python as [Python sinks](#python-sources-and-sinks); `dummy` prints each message |

The export stops, with the reason, on what a service can't run the same way as MageML yet:
Pulsar, and, for an image, passwords written in the file (a run on this machine passes
them to the engine through its environment).

## Connectors at a glance

Every stream is at least once: a batch is acknowledged only after its sinks wrote it, so a
crash or restart can repeat the batches that were in flight, and never loses one. "Repeats
absorbed" names how a sink writes a repeated batch only once, where it can. A Kafka to
Kafka stream, or Kafka to PostgreSQL, can be
[exactly once](#exactly-once-kafka-to-kafka) instead.

| `connector_type` | Source: acknowledged | Source: instances | Sink: confirmed | Repeats absorbed | Unlike MageML |
| --- | --- | --- | --- | --- | --- |
| [`kafka`](#kafka-and-azure-event-hubs) | Offsets committed after the sinks | One per partition | Idempotent producer, `acks=all` | Producer retries; positions survive restarts | `offset` applies until the group commits |
| [`azure_event_hub`](#kafka-and-azure-event-hubs) | As Kafka, through the Kafka endpoint | One per partition | | | Standard tier or above |
| [`webhook`](#webhooks) | `200` answered after the sinks | Any | | `Idempotency-Key` within its window | Service only |
| [`rabbitmq`](#rabbitmq) | Delivery acked after the sinks | Competing consumers | Publisher confirms | No (`message_id` for consumers) | Blocks must not ack |
| [`nats_js`](#nats-jetstream) | Acked after the sinks | Competing consumers | JetStream acks | Message ids, within the duplicate window | Pull consumers only |
| [`ibm_mq`](#ibm-mq) | Syncpoint committed after the sinks | Competing consumers | Syncpoint commit | No | |
| [`activemq`](#activemq) | Cumulative ACK after the sinks | Competing consumers | Receipt of the batch's last frame | No | |
| [`amazon_sqs`](#amazon-sqs) | Deleted after the sinks; visibility kept while a batch runs | Competing consumers | | | MageML deletes on receipt; `MANUAL` refused |
| [`google_cloud_pubsub`](#google-cloud-pubsub) | Acked after the sinks; deadlines extended | Competing subscribers | Publish answered | No | |
| [`mongodb`](#mongodb) | Resume token saved in the database | One | Bulk write | Upserts with `unique_constraints` | |
| [`postgres`](#postgresql-changes) (source) | End LSN confirmed to the slot | One | | | Position kept in the slot |
| [`influxdb`](../guides/streaming/sources/influxdb.md#on-the-engine) (source) | End of the last window saved in the stream's state after the sinks | One | | | Windows moved back by `time_delay` |
| [`kinesis`](../guides/streaming/sources/kinesis.md#on-the-engine) (source) | Each shard's last sequence saved in the stream's state after the sinks | One | | | Reshards followed; first start at the latest records |
| [`mysql`](#mysql-changes) (source) | Transaction end saved in the stream's state | One | | | Engine only |
| [`object_storage`](#files) (source) | Next row saved in the stream's state, or in the table under exactly once | One | | Exactly once into PostgreSQL, Iceberg or Delta | Engine only |
| [`postgres`](#postgresql) (sink) | | | Transaction committed | Upserts with `unique_constraints` | |
| [`clickhouse`](#clickhouse) | | | Insert answered | Insert tokens | |
| [`kinesis`](../guides/streaming/destinations/kinesis.md#on-the-engine) (sink) | | | Every record of the batch in (refused records sent again) | No | 500 records and 5 MiB a call |
| [`mysql`](../guides/streaming/destinations/mysql.md#on-the-engine) (sink) | | | Transaction committed | Upserts with `unique_constraints` and `unique_conflict_method: UPDATE` | A new field adds a column |
| [`mssql`](../guides/streaming/destinations/mssql.md#on-the-engine) (sink) | | | Transaction committed | Upserts with `unique_constraints` and `unique_conflict_method: UPDATE` | A new field adds a column |
| [`elasticsearch`, `opensearch`](#elasticsearch-and-opensearch) | | | Bulk answer, every document written | Same `_id` replaces the document | Messages are the documents (0.2) |
| [`influxdb`](#influxdb) | | | Write answered | Same measurement, tags and time replace the point | Each batch is one request; messages without a time get distinct nanoseconds |
| [`iceberg`](#apache-iceberg) | | | Commit with the batch's data files landed | Exactly once from Kafka (positions in the table) | Commits group the batches ready |
| [`delta`](#delta-lake) | | | Commit with the batch's data files landed | Exactly once from Kafka (positions in the table's log) | Commits group the batches ready |
| [`object_storage`](#object-storage), `amazon_s3`, `google_cloud_storage` | | | Object written | Same object name | Buffers acknowledged after writing |
| [`http`](#http-and-feast-sinks) | | | `2xx` | `Idempotency-Key`, for receivers that dedupe | |
| [`feast`](#http-and-feast-sinks) | | | `2xx` | Online pushes are upserts | |
| [Python sinks](#python-sources-and-sinks): `bigquery`, `snowflake`, `redshift`, `duckdb`, `trino`, `oracledb`, `@streaming_sink` | | | The sink's `batch_write` returned | No | Each in a Python worker of its own |
| [`amplitude`](#amplitude-sink) | | | `2xx` from the Batch Event Upload API | Each event's `insert_id`, kept 7 days | Up to 2,000 events a request |

## How a stream runs

- Settings go into the service's manifest with `env_var()` kept as a reference. The service
  reads those variables itself; the blocks never get them.
- A position moves on only after every sink took the batch. A batch that still fails after
  its retries (the pipeline's retry settings, 3 by default) stops the stream, and the
  position stays where it was, so no message is lost.
- A sink with `dead_letter: true` takes the messages a block fails on, each with its error
  in a `mage-error` header (and the stream's name in `mage-stream`), while the rest of their
  batch flows on; a batch is acknowledged only once both are written, and a failing
  dead-letter sink is retried until it works. A block can see a message more than once
  while its batch is split to find the failing ones. In the editor, `Execute pipeline` does
  not write to the dead-letter sink.

  ```yaml
  connector_type: kafka
  bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
  topic: orders_dead_letters
  dead_letter: true
  stop_after_refused: 100          # messages refused in a row before the stream stops
  ```
- **When the code is the problem**, the messages stay in the source:
  - A block that cannot run (it does not load, a package is missing, its worker does not
    start) stops the stream after the retries, with the state `failed` and nothing in the
    dead letters.
  - Blocks that refuse 100 messages in a row, with none taken in between, stop the stream
    too: the change that broke them would send the whole topic to the dead letters. The
    messages refused before the last batch are there. `stop_after_refused` on the
    dead-letter sink sets another number, and `0` never stops. A lookup with
    `missing: dead_letter` counts as a block that refuses.
- **A stop** (`SIGTERM`, a deployment) reads nothing more, finishes the batches in flight for
  up to 20 seconds and commits them. A batch that needs longer is left where it was, and the
  next start reads it again; it never goes to the dead letters. Give the container more time
  than that: `stop_grace_period: 30s` in Compose (Docker's default is 10 s).
- `GET /v1/streams` keeps `last_error` with `last_error_at` after the stream recovered, so
  compare the time with now. The stream runs well when its `state` is `running` and its lag
  does not grow.
- **Sink names.** Sinks that name objects or deduplicate by position (object storage,
  ClickHouse insert tokens, NATS message ids, HTTP idempotency keys) use
  `<stream>:<partition>:<position>`. Kafka positions are offsets and survive a restart, so
  the stream's name is enough. Other sources number their messages from 1 again at each
  start, so these sinks name the stream and its run: a restart never overwrites what the
  last run wrote or drops a new message as a duplicate, and a batch retried within a run
  keeps its keys.
- The image builds the engine with the connectors the pipeline uses. Kafka support
  (librdkafka) makes the first build a few minutes longer.

## Message shapes

What blocks receive, as MageML's sources hand it over:

| Source and settings | A block gets |
| --- | --- |
| JSON messages (the default) | Each message's JSON value |
| `serialization_method: RAW_VALUE` | The bytes (a Rust block takes `Vec<Vec<u8>>`); text for SQS |
| `serialization_method: AVRO` (Kafka) | JSON decoded with the registry's schemas |
| `serialization_method: PROTOBUF` (Kafka) | JSON as `MessageToDict` writes it |
| Kafka with `include_metadata: true` | `{"data": <value>, "metadata": {"key", "partition", "offset", "time", "topic"}}` |
| `azure_event_hub` | `{"data": <the body as text>}` |
| `rabbitmq` | `Payload(method, properties, body)`, `body` in bytes |
| `google_cloud_pubsub` | `{"data": <the body as text>, "metadata": {"attributes": {...}}}` |
| `activemq` | The body as text |
| `mongodb` | The change as JSON: ObjectIds as hex, dates ISO 8601, decimals exact |
| `postgres` | The changed row, with `_mage_operation`, `_mage_schema`, `_mage_table`, `_mage_lsn`, `_mage_commit_time` |

A message with metadata, `{"data": ..., "metadata": {...}}` (what `include_metadata` gives
blocks), reaches each sink as MageML's sink takes it:

| Sink | Writes |
| --- | --- |
| Kafka | `data` to `metadata.dest_topic` (or the sink's topic), with `metadata.key` and `metadata.time` |
| RabbitMQ, ActiveMQ, NATS | `data`, with the metadata as the message's headers |
| IBM MQ | `data` (text as it is) when the message has both fields |
| Google Cloud Pub/Sub, object storage | `data` |
| PostgreSQL, MySQL, SQL Server, ClickHouse | `data`'s columns and a `metadata` column, for a message of exactly those two fields |
| Delta Lake, Iceberg | `data`'s columns |
| Other sinks | The message as it is |

- A Python transformer whose first parameter is annotated `pl.DataFrame` (or `pd.DataFrame`)
  gets each batch as a table, one row per message, and can return one. The service sends
  such a batch as JSON lines that Polars reads in one pass, with no Python object per
  message. Every message must be a JSON object; with a dead-letter sink, one that is not
  goes there.

  ```python
  import polars as pl

  @transformer
  def score(messages: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
      return messages.with_columns(total=pl.col('price') * pl.col('units'))
  ```
- Rust transformers run in one program the service starts with the stream, outside its own
  process. Messages reach it as their bytes, with no JSON written again on the way, and a
  program that exits is started again for the next batch.
- Large integers keep every digit from source to sink inside the engine; a Python block
  reads a JSON number with a fraction as a float.

## Throughput

Measured on a laptop (Apple silicon, the systems in Docker, one partition, release build,
500,000 messages of about 120 bytes, batches of 5,000; measured again 2026-11-18), from
the first message written to the last, from Kafka through one block:

| Block | Into | Messages a second |
| --- | --- | --- |
| Python, returns its messages | Kafka | 589,000 |
| Python, adds two fields | Kafka | 487,000 |
| Python, Polars, converts the messages itself | Kafka | 561,000 |
| Python, takes a `pl.DataFrame` | Kafka | 694,000 |
| Rust, returns its messages | Kafka | 903,000 |
| Rust, adds two fields (as JSON values) | Kafka | 688,000 |
| Python, returns its messages | Parquet files | 521,000 |
| Python, returns its messages | ClickHouse | 254,000 |
| Python, returns its messages | PostgreSQL (COPY) | 206,000 |
| Python, returns its messages | NATS JetStream | 197,000 |
| Python, returns its messages | RabbitMQ (publisher confirms) | 32,000 |
| Python, returns its messages | IBM MQ (emulated amd64 server) | 15,000 |

Read from other sources into Kafka through a Python block:

| Source | Messages a second |
| --- | --- |
| NATS JetStream (one pull consumer) | 242,000 |
| PostgreSQL changes (one slot, through Docker's network) | 205,000 |
| MySQL changes (the binary log, through Docker's network; 200,000 rows, 2026-11-28) | 262,000 |
| MySQL initial copy (one consistent snapshot; 200,000 rows, 2026-11-28) | 299,000 |
| RabbitMQ (one queue) | 16,000 to 27,000 |
| IBM MQ, one connection (emulated amd64 server) | 1,900 |
| IBM MQ, four connections | 4,600 |

The engine's own path from Kafka to Kafka carries about 900,000 messages a second while
each partition reads at most 8 batches past the commits the broker confirmed, which bounds
what a lost assignment reads again; a Python block's JSON round trip, or parsing each
message into a `Value` in Rust, costs the rest. A Rust block that takes `Vec<Vec<u8>>` or a `DataFrame` avoids most of it. RabbitMQ and IBM MQ are limited by their brokers. IBM MQ
reads one message per round trip under syncpoint, so `connections` (at the cost of queue
order) is what raises it. Larger `batch_size` values raise these. PostgreSQL sends each change in its own message;
the server alone decodes about 1.3 million a second and streams about 370,000 inside its
container, so on a laptop Docker's network is the limit.
`integration_tests/benchmark/test_stream_benchmark.py` measures them on your machine.

## Connectors

### Kafka and Azure Event Hubs

```yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders
consumer_group: orders-clean
batch_size: 250    # messages per batch
timeout_ms: 200    # a smaller batch runs after this long
security_protocol: SASL_SSL
sasl_config:
  mechanism: PLAIN
  username: "{{ env_var('KAFKA_USER') }}"
  password: "{{ env_var('KAFKA_PASSWORD') }}"
```

- `mechanism: OAUTHBEARER` with `oauth_token_url`, `oauth_client_id`,
  `oauth_client_secret` (an `env_var()` reference) and an optional `oauth_scope` signs in
  with an OAuth client credentials grant, as MageML does: the credentials and scope go in
  the form to the token URL. A token serves every client of the service with the same
  settings until a minute before it expires (`expires_in`, or an hour), and librdkafka asks
  for the next one before then. A refused grant fails the connection check and the start
  with the token server's answer.
- The Kafka sink takes a message `{"data": ..., "metadata": {"dest_topic", "key", "time"}}`
  apart as MageML's does: it writes `data` (the whole message when it has no `data`) to
  `dest_topic` when the message names one, with `key` as the message's key and `time`
  (epoch milliseconds) as its timestamp. A stream that reads with `include_metadata` keeps
  each message's key and time this way, and a transformer can route messages to topics.
  A stream without blocks writes other messages as they are, with the key they were read
  with. After a block the engine cannot tell which message a result came from, so results
  without a key in their metadata go out without one, and the log says so once when the
  source's messages had keys. Name the key on the sink:

  ```yaml
  key: card_id        # a field of the message, or a path such as card.id
  envelope: false     # write the whole message, also when it has a field named data
  ```

  `envelope: false` is for messages that have a field `data` of their own, which the sink
  otherwise takes for the envelope and writes without the fields around it. Dead letters
  are written as the source received them.
- `serde_config: {serialization_method: RAW_VALUE}` and `include_metadata` do not go
  together. With `include_metadata` alone, a value that is not JSON arrives as text in
  `data`, so a block can refuse it with a reason.
- `offset` (with `partitions`, as in MageML) reads the listed partitions without the consumer
  group's rebalancing, each starting at the offset (`beginning`, `end`, an `int`, or a
  `timestamp` in milliseconds) when the group has nothing committed for it, and at the
  committed position after that. MageML seeks at every start, which in a service would read
  everything again after each restart; to read from the offset again, use a new
  `consumer_group`.
- A broker restart pauses the stream, which goes on where it was once the broker is back;
  it is tested with no message lost, and after a graceful stop none written twice (a killed
  broker can make the producer send a batch again under new sequence numbers). A
  broker down longer than the group's session timeout (45 seconds by default) takes the
  partitions away: the stream gets them back after the restarted broker drops the old
  member (another session timeout), and reads again the batches it wrote but had not
  committed when the broker went down. A broker down for minutes is tested too
  (`make -C integration_tests test-kafka-outage`).
- A one-broker cluster in a slow controlled shutdown can answer with no brokers, and
  librdkafka then forgets the broker. The source and the sink each check every 10 seconds
  that a broker answers; after 30 seconds without an answer they connect to
  `bootstrap_server` again (`Kafka source, no broker answered ...` in the service log).
  Without this, a stream stood still after such a restart until the producer's messages
  timed out (5 minutes), or for good.
- librdkafka's warnings and errors go to the service log, as `Kafka source, librdkafka
  <facility>: ...` lines. `librdkafka: {debug: cgrp}` adds its consumer group log, for a
  stream that does not get its partitions.
- `include_metadata: true` hands blocks Mage's
  `{"data": <value>, "metadata": {"key", "partition", "offset", "time", "topic"}}`; a key
  that is not UTF-8 is its base64 text.
- An Azure Event Hubs source (Mage's `azure_event_hub`) is read through the namespace's
  Kafka endpoint, which needs the Standard tier or above: the event hub is the topic, the
  consumer group is Kafka's, and the connection string, set as an environment variable, is
  the password. Blocks get `{'data': <the body as text>}`, as from Mage's source. The
  mapping is tested against the endpoint's settings, not against a live namespace.
- Avro messages in Confluent's format (Mage's `serialization_method: AVRO`) are decoded by
  the service with the schemas of the schema registry, each read once, and the blocks get
  JSON: records as objects, unions as their value, decimals as exact strings, dates and
  timestamps as ISO 8601 text, bytes as base64. A message that is not Avro fails on its own,
  with the reason in its dead letter's `mage-error` header.

  ```yaml
  serde_config:
    serialization_method: AVRO
    schema_registry_url: https://registry.example.com
    schema_registry_username: "{{ env_var('REGISTRY_USER') }}"
    schema_registry_password: "{{ env_var('REGISTRY_PASSWORD') }}"
  ```
- Protobuf messages (Mage's `serialization_method: PROTOBUF`) are decoded by the service
  too. The export imports the class `schema_classpath` names, as MageML's source does, and
  puts its descriptors (its `.proto` file and the files that file imports) in the build, so
  the service needs neither the class nor the `protobuf` package. Blocks get the JSON
  `MessageToDict` gives: field names in lowerCamelCase, 64-bit integers as strings, enums by
  name, bytes as base64, fields at their default value left out, timestamps as RFC 3339 text.
  A message that does not parse fails on its own, with the reason in its dead letter's
  `mage-error` header. Without `schema_classpath`, messages are read as JSON, as in MageML.

  ```yaml
  serde_config:
    serialization_method: PROTOBUF
    schema_classpath: my_project.schemas.orders_pb2.Order
  ```
- IBM Event Streams credentials: see [IBM Cloud](../integrations/ibm-cloud.md).

#### Bounded streams: read a range, then finish

```yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders
consumer_group: orders-backfill
auto_offset_reset: earliest
stop_at: end
```

With `stop_at`, a stream reads its topics up to a bound and then finishes: the stream's
state turns `finished`, and it reads nothing more. Run the same pipeline over history to
backfill a table, rebuild state, or score a model on last month's messages, then run it
live without `stop_at`.

| `stop_at` | Reads |
| --- | --- |
| `end` | Every partition up to where it ended when the stream started; newer messages wait for the next stream |
| a time in milliseconds since the epoch | The messages before that time |

- A bounded stream reads every partition of its topics itself, without the group's
  rebalancing, so no other member takes part of the range. Each partition starts at the
  group's committed offset, else at `auto_offset_reset` (or where `offset` says).
- The group's offsets are committed up to the bound, never past it: a later stream reads
  from there.
- It works with `delivery: exactly_once`: into PostgreSQL, the partitions start where
  `mageml_stream_positions` says.
- In MageML, the same setting reads up to the bound and ends the run.

#### Savepoints: deploy a new version with the state

A savepoint keeps a stream's state (keyed state, open windows) with the Kafka offsets it
reflects, to start a new version from, or to go back to. Take one of a stopped service, then
start the new version from it:

```bash
docker stop orders-service                      # a graceful stop commits and saves state
docker run --rm -v orders-data:/var/lib/mage-service orders:v1 \
  mage-service savepoint before-v2
docker run -d -v orders-data:/var/lib/mage-service \
  -e MAGE_SERVICE_START_FROM_SAVEPOINT=before-v2 orders:v2
```

```text
orders_counts: savepoint before-v2 with 2 state files and the offsets of 2 partitions.
```

Or take one while the service runs, without stopping it:

```bash
curl -X POST -H "Authorization: Bearer $MAGE_SERVICE_TOKEN" \
  "$SERVICE/v1/streams/orders_counts/savepoints" -d '{"name": "before-v2"}'
```

```json
{"pipeline": "orders_counts", "name": "before-v2", "files": 2, "partitions": 2, "paused_ms": 1180}
```

The stream pauses, finishes its batches in flight and commits their positions (with its state
saved first), the savepoint is taken as of that point, and the stream resumes, usually within
a second or two. A stream that does not settle within two minutes is resumed with no
savepoint (503); one already paused stays paused.

- The savepoint is kept with the state: `savepoints/<name>/` in the data volume's state
  folder, or under `MAGE_SERVICE_STATE_URL`, so every instance can start from it.
- Started from it, the stream's state files become the savepoint's (newer ones are removed)
  and each partition starts at the savepoint's offset when it is first assigned.
- It restores once: a restart with the setting still there goes on from where the stream got
  to. To roll back again, take another savepoint name or start from an older one.
- Savepoints keep Kafka offsets; streams with other sources are skipped. A stream with
  exactly-once delivery into PostgreSQL keeps its offsets in PostgreSQL and refuses the
  setting.
- Tested with a stream that counts per key: started from a savepoint after reading on past it,
  the messages after the savepoint were counted again from the counts it kept, the same as the
  first time.
- Broadcast values are not part of a savepoint: a stream started from one keeps the values
  set since.

#### SQL blocks

A stream's SQL transformers run in the engine on Polars SQL: the export builds the engine with
SQL when a stream has one, and a stream whose transformers are all SQL runs without Python.
See [SQL blocks](../guides/streaming/introduction.md#sql-blocks) for what a query reads.

#### Broadcast values

Thresholds, rules, flags and model versions that blocks read change while the service runs:

```bash
curl -X PUT -H "Authorization: Bearer $MAGE_SERVICE_TOKEN" \
  "$SERVICE/v1/streams/payments/broadcast/fraud_threshold" -d '{"value": 0.92, "by": "ana"}'
curl -H "Authorization: Bearer $MAGE_SERVICE_READ_TOKEN" "$SERVICE/v1/streams/payments/broadcast"
```

Each batch runs with the values it started with, in every block. The service log says when the
values a stream runs with change (`broadcast values now fraud_threshold@3`), and with several
instances on `MAGE_SERVICE_STATE_URL` each reads them every second. Every version is kept under
`GET .../broadcast/{name}/history`. Blocks read them as [Broadcast values](../guides/streaming/introduction.md#broadcast-values)
describes.

#### Exactly once, Kafka to Kafka

```yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders
consumer_group: orders-clean
delivery: exactly_once
```

With `delivery: exactly_once` on the source, the sinks' messages and the source's offsets
commit in one Kafka transaction, about once a second or sooner, so a consumer that reads
with `isolation.level=read_committed` sees each output once, through crashes, restarts and
rebalances. The default, `at_least_once`, can write again the batches in flight at a
crash. Tested with 100,000 messages and the engine killed (SIGKILL) three times
mid-stream: each output once (`integration_tests/kafka/test_exactly_once.py`); the same
test at least once wrote 2,520 of 20,000 twice. A transaction commits as soon as a
partition holds half the batches it may, while it reads the other half, so Kafka to Kafka
runs as fast as at least once (67,500 against 66,000 messages a second on a laptop).

- The source and every sink, the dead-letter sink included, must be Kafka on the source's
  cluster: the export and the service refuse anything else, saying which connector is not.
- A sink write that fails aborts the transaction; what it wrote stays invisible to
  `read_committed` consumers, and the stream reads again from the last committed offsets.
  See [when a transaction is lost](#when-an-exactly-once-transaction-is-lost).
- Each instance writes with its own `transactional.id`, `mageml-<pipeline>-<instance>`
  (`MAGE_SERVICE_INSTANCE_ID`, else the host name), so a restarted instance fences the one
  it replaces. Kafka's group generation fences an instance that lost its partitions.
- Keyed state (`state_key`) is saved as a change file per save, kept as unconfirmed until
  its transaction commits; after a crash, the change files of transactions that did not
  commit are dropped, so each message counts once. A save costs about 5 ms with a million
  keys. Tested by ending the engine right after a state
  save, before its transaction commits: each key's count came out 1, 2, ... with no gap or
  repeat.
- Windows keep their open windows the same way. Tested with 100,000 messages in 100-second
  windows per key and the same three crashes: 9,990 windows, each output once with its 10
  messages; with the fallback off, 158 windows were lost.
- With several instances, keep state in an object store (`MAGE_SERVICE_STATE_URL`): a
  partition that moves to another instance then finds its state there.
- Consumers that read with `read_uncommitted` (kafka-python's default, not librdkafka's)
  also see the messages of aborted transactions.

#### Exactly once, Kafka to PostgreSQL

The same `delivery: exactly_once` on a Kafka source whose sinks, dead letters included, are
all PostgreSQL: the rows of every sink and the source's next offsets commit in one
PostgreSQL transaction, about once a second or sooner. A table without a unique constraint
then gets each message's rows once, through crashes, restarts and rebalances.

- The offsets are kept in `mageml_stream_positions`, in the first sink's schema, one row per
  stream and partition. When the stream starts, or is assigned a partition, the partition
  starts where that table says; a partition it has no row for starts as at least once does
  (the group's committed offset, else `auto_offset_reset`). The consumer group's own offsets
  are neither used nor written, so `kafka-consumer-groups` and other monitors of the group
  show the whole topic as lag. Watch the lag in `GET /v1/streams` or
  `mage_service_stream_lag_messages` instead. The Iceberg and Delta sinks work the same way.
- The topic's id is kept with its offsets. When the topic was deleted and created again
  under the same name, the stream says so in the log and starts it as `auto_offset_reset`
  says, instead of going on from an offset of the old topic.
  The id is one more row per partition, whose partition name ends in `#topic`: leave those
  rows out of a query that adds up or compares offsets.
- Taking a partition raises its epoch in the table, and a commit updates a partition's
  offset only at the epoch its instance took it: an instance that lost a partition to
  another commits nothing of it, and stops.
- Every sink must write to one database as one user (the same host, port, database and
  username); the service refuses others, naming the sink.
- A failed write or commit leaves nothing of the transaction, and the stream reads again
  from the kept offsets. See [when a transaction is lost](#when-an-exactly-once-transaction-is-lost).
- No transaction stays open while the stream is idle: one begins with the next batch.
- Tested with 50,000 messages into a table without a unique constraint and the engine
  killed (SIGKILL) three times mid-stream: each message one row
  (`integration_tests/kafka/test_exactly_once_postgres.py`); the same test at least once
  wrote 2,600 of them twice.

#### When an exactly-once transaction is lost

A lost connection to the database or the broker (a failover, a restart, an administrator
ending connections) aborts the open transaction: nothing written since the last commit is
visible. The stream then starts again by itself from that commit, after 1 s, doubling up to
10 s while it keeps failing, and the wait goes back to 1 s once a run lasts a minute. Nothing
is lost or written twice, and a run without an orchestrator (`mage start`, a dev run) carries
on when the connection comes back.

- While it waits, the stream reads as `failed`, with the reason and when it starts again,
  and `/healthz` answers 503, so an orchestrator that restarts the container still can.
- `restarts` in `GET /v1/streams` and `mage_service_stream_restarts_total` count them.
- A failure that does not pass on its own (a sink rejecting the data, an instance whose
  partition another instance took) stops the stream as before: it needs a person.
- A connection lost between transactions is opened again without a restart.
- Tested by ending the engine's PostgreSQL connections every second while 20,000 messages
  arrive, into a table without a unique constraint: two restarts, each message one row
  (`integration_tests/kafka/test_exactly_once_connection_loss.py`).

#### Exactly once, Kafka to Iceberg

The same `delivery: exactly_once` on a Kafka source with one `iceberg` sink and no dead
letters: each commit appends the data files of its batches and sets the source's next
offsets as table properties in the same Iceberg commit, so the table gets each message once
through crashes, restarts and rebalances.

- The offsets are the table properties `mageml.stream.<pipeline>.position.<topic>/<partition>`.
  When the stream starts, or is assigned a partition, the partition starts there; one with
  no property starts as at least once does. Table properties outlive snapshot expiry and
  compaction.
- Taking a partition writes a claim token of the instance (`.claim.<topic>/<partition>`);
  each commit first reloads the table and commits nothing when another instance claimed one
  of its partitions. Iceberg re-applies a commit that raced another one, so an instance that
  lost its partitions and commits in the moment between that check and its commit, while
  another claims them, adds that one commit's rows twice.
- Commits run about once a second while batches arrive. Larger batches (`batch_size`,
  `timeout_ms`) make fewer, larger commits and files.
- Tested with 20,000 messages and the engine killed (SIGKILL) three times mid-stream: each
  message one row (`integration_tests/iceberg/test_iceberg_stream.py`).

#### Exactly once, Kafka to Delta Lake

The same `delivery: exactly_once` on a Kafka source with one `delta` sink and no dead
letters: each commit appends the data files of its batches and sets the source's next
offsets as application transactions (`txn` actions) in the same Delta commit, so the table
gets each message once through crashes, restarts and rebalances.

- The offsets are application transactions with app id
  `mageml-<pipeline>-<topic>/<partition>` and the next offset as version. When the stream
  starts, or is assigned a partition, the partition starts there; one without starts as at
  least once does. Spark reads the same actions for its own exactly-once writes
  (`txnAppId`, `txnVersion`).
- An instance remembers the offset it found or last committed for each partition. A commit
  first reads the table's latest version and commits nothing when one of its partitions
  moved since (another instance committed it). A commit that races another one setting
  the same partition's offset is refused by Delta's conflict check, so two instances never
  both commit a partition's rows.
- Commits run about once a second while batches arrive. Larger batches (`batch_size`,
  `timeout_ms`) make fewer, larger commits and files.
- Tested with 20,000 messages and the engine killed (SIGKILL) three times mid-stream: each
  message one row (`integration_tests/delta/test_delta_stream.py`).

### Webhooks

A `webhook` source takes JSON messages over HTTP at `POST /v1/streams/<pipeline>/messages`:
a JSON array, one JSON message, or JSON lines (`Content-Type: application/x-ndjson`).

```yaml
connector_type: webhook
answer_within_seconds: 30        # how long a sender waits for delivery
dedupe_window_seconds: 86400     # how long an Idempotency-Key is remembered
signature:                       # optional: an HMAC-SHA256 of the body, as GitHub sends
  header: X-Hub-Signature-256
  prefix: "sha256="
  secret: "{{ env_var('WEBHOOK_SECRET') }}"
```

```bash
curl -X POST "$SERVICE/v1/streams/orders_stream/messages" \
  -H "Authorization: Bearer $MAGE_SERVICE_INGEST_TOKEN" \
  -H "Idempotency-Key: order-1042" \
  -d '[{"order_id": 1042, "amount": 12.5}]'
```

- The answer is `200` only once every sink took the messages. `503` with `Retry-After` means
  the stream is busy or stopped, `504` that delivery was not confirmed in time: retry with
  the same `Idempotency-Key`, and nothing is written twice within the dedupe window.
- `MAGE_SERVICE_INGEST_TOKEN` can only send messages, so senders never hold the service token.
- Senders that cannot set an `Idempotency-Key` header, but put an id in each message, set
  `idempotency_key_field` (such as `uuid`): a request without the header is deduplicated by
  that field of its messages.
- `connector_type: amplitude` is a webhook source for Amplitude's Webhook destination, with
  `idempotency_key_field: uuid`; see [Amplitude](../data-integrations/sources/amplitude.md#streams).
- A request larger than the stream's batch size in bytes gets `413`.

### NATS JetStream

MageML's `nats_js` source and sink run as they are:

```yaml
connector_type: nats_js
server_url: nats://nats:4222
stream_name: orders          # made when it does not exist
subject: orders.new
consumer_name: scorer        # the durable consumer; the stream's name by default
batch_size: 500
timeout: 0.5                 # seconds a smaller batch waits
ack_wait: 120                # seconds before an unacknowledged message comes again
user_credentials: [reader, "{{ env_var('NATS_PASSWORD') }}"]   # or a .creds file
```

- The source is a durable pull consumer. Each message is acknowledged after every sink took
  its batch; several instances share the consumer's messages, so order across them is not
  kept. A consumer the service makes allows ten batches unacknowledged, since JetStream's
  default of 1,000 is smaller than a large batch. `consumer_type: PUSH` is refused: the
  same durable consumer cannot be read both ways.
- The sink publishes each message with a `Nats-Msg-Id` made from the stream, partition and
  position ([sink names](#how-a-stream-runs)), so JetStream drops a message that a retried
  batch publishes again within its duplicate window, and confirms a batch once JetStream acknowledged all of it. Without
  `stream_name` it publishes to the stream that takes the subject, as MageML's does. A
  `{"data": ..., "metadata": {...}}` message publishes its data with the metadata as headers.

### Amazon SQS

MageML's `amazon_sqs` source runs with its settings, and a few of its own:

```yaml
connector_type: amazon_sqs
queue_name: orders            # or queue_url
batch_size: 100
wait_time_seconds: 20         # the long poll (20 by default, the most SQS allows)
receivers: 4                  # long polls at once, each up to 10 messages
visibility_timeout: 60        # optional; the queue's by default
region: eu-west-1             # or AWS_REGION
endpoint_url: http://localhost:9324   # optional, for another SQS server
```

- Credentials are the AWS chain the S3 sink uses: `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY`, a web identity (EKS service accounts), the ECS task role or the
  instance role.
- A message is deleted only once every sink took its batch. MageML deletes it when it is
  received (`AFTER_RECEIVED`), which loses it if the pipeline fails; `MANUAL`, which hands
  blocks the message to delete, is refused.
- While a batch runs, its messages stay invisible to other consumers (the source extends
  their visibility at half its timeout), so a slow batch is not read twice. A message not
  deleted, because the service stopped or died, comes back after its visibility timeout.
- Several instances read one queue as competing consumers; order holds per message group
  only on a FIFO queue with one instance. With `RAW_VALUE`, blocks get each body as text,
  as in MageML.
- SQS returns at most 10 messages a call: `receivers` sets how many calls wait at once.

### Google Cloud Pub/Sub

MageML's `google_cloud_pubsub` source and sink run with their settings:

```yaml
connector_type: google_cloud_pubsub
project_id: shop
topic_id: orders
subscription_id: scorer       # source: made on the topic when missing
batch_size: 500
receivers: 2                  # source: pulls at once, each up to 1,000 messages
ack_deadline: 60              # source: optional; the subscription's by default
```

- Credentials are the Google chain the GCS sink uses: `GOOGLE_APPLICATION_CREDENTIALS`,
  application default credentials, or the metadata server (GKE workload identity, Cloud
  Run). `path_to_credentials_json_file` names a file on your machine and is refused;
  `pubsub_emulator_host` (or `PUBSUB_EMULATOR_HOST`) reads an emulator.
- Blocks get each message as MageML hands it over: `{"data": <the body as text>,
  "metadata": {"attributes": {...}}}`.
- A message is acknowledged only once every sink took its batch, and while a batch runs its
  messages' ack deadlines are extended, so a slow batch is not delivered twice. One not
  acknowledged comes back after its deadline. Several instances share a subscription.
- The sink publishes as MageML does (an object's `data`, or the object, as JSON; a string
  as its text), up to 1,000 messages a request, and confirms the batch once Pub/Sub took
  every message. Pub/Sub has no idempotent publish: a batch written again after a failure
  is published again.

### MongoDB

MageML's `mongodb` source (a change stream) and sink run as they are:

```yaml
connector_type: mongodb
connection_str: "{{ env_var('MONGO_URL') }}"
database: shop
collection: orders           # without it, the whole database is watched
full_document: updateLookup  # the document after an update
batch_size: 200
```

- Each change reaches the blocks as JSON: ObjectIds as their hex text, dates as ISO 8601
  text, decimals as exact text, binary as base64, the cluster time as `{"t", "i"}`.
- Once every sink took a batch, the resume token of its last change is saved in the
  database's `_mage_stream_checkpoints` collection (`checkpoint_collection` changes it), which
  the stream does not watch, so a restarted service resumes after it, on any machine. A
  change stream is read by one instance. If the token is no longer in the oplog, the stream
  stops and says which document to delete to start at the current time.
- The sink inserts a batch at once; with `unique_constraints`, a message with those fields
  updates or inserts the document they select, the last message of a key in a batch winning.
  Integers past 64 bits are stored as Decimal128 with every digit. A message that is not an
  object is stored as `{"data": ...}`, as in MageML.
- A connection string with a password written in the file is refused; read it with
  `env_var()`.

### RabbitMQ

The `rabbitmq` source and sink take MageML's settings:

```yaml
connector_type: rabbitmq
connection_host: rabbitmq.example.com
connection_port: 5672
url_protocol: amqps              # amqp or amqps
amqp_url_virtual_host: orders
username: orders
password: "{{ env_var('RABBITMQ_PASSWORD') }}"
queue_name: orders
batch_size: 250                  # source: messages per batch
batch_timeout: 0.2               # source: seconds before a smaller batch runs
prefetch_count: 1000             # source: deliveries the broker sends ahead
```

- Blocks get each message as MageML's RabbitMQ source hands it, `Payload(method,
  properties, body)` with `body` in bytes, so blocks written for MageML run unchanged.
  The service acknowledges deliveries itself after the sinks: blocks must not ack them, and
  `consume_config.auto_ack` is refused.
- A delivery is acknowledged only once every sink took its batch. Deliveries not acknowledged
  when the service stops or dies go back to the queue, so a restart repeats at most the
  batches that were in flight.
- The sink publishes persistent, mandatory messages and waits for the broker's publisher
  confirms. A message no queue takes, or one the broker refuses, stops the stream with the
  reason, and its input stays unacknowledged. A sink takes `exchange` and `routing_key`
  (the queue by default); each message's `message_id` is `<stream>:<partition>:<position>`,
  the same on a replay, for consumers that dedupe.
- One queue has no partitions: several service instances share it as competing consumers,
  so order holds only with one instance.

### ActiveMQ

MageML's `activemq` source and sink (STOMP) run with their settings:

```yaml
connector_type: activemq
connection_host: mq.example.com
connection_port: 61613
queue_name: orders
username: orders
password: "{{ env_var('ACTIVEMQ_PASSWORD') }}"
batch_size: 100               # source
batch_timeout: 0.5            # source: seconds before a smaller batch runs
prefetch: 1000                # source: messages the broker sends ahead
```

- Blocks get each body as text, as in MageML. Once every sink took a batch, one cumulative
  ACK of its last message acknowledges it; messages not acknowledged when the service stops
  or dies go back to the queue.
- The sink sends each message persistent, as MageML does (an object's `data`, or the object,
  as JSON, its `metadata` as headers), and a batch is confirmed by the broker's receipt of
  its last frame, within `receipt_timeout` seconds (30). The next batch is sent meanwhile.
- The connection is plain STOMP, as in MageML.

### IBM MQ

An `ibm_mq` source reads under syncpoint and commits after the sinks; an `ibm_mq` sink puts
under syncpoint and commits as the receipt. The image includes IBM's MQ client, which IBM
publishes for Linux x86-64 only: build with `--platform linux/amd64`. Settings, TLS and
gotchas: [IBM MQ](../integrations/ibm-cloud.md#ibm-mq).

### PostgreSQL changes

MageML's `postgres` source reads changes by logical replication (pgoutput), with its
settings:

```yaml
connector_type: postgres
host: db.example.com
database: shop
user: replicator              # a role with REPLICATION
password: "{{ env_var('PG_PASSWORD') }}"
replication_slot: orders_slot # mage_slot by default
publication_name: orders_pub  # mage_pub by default
tables: [public.orders]       # without it, every table of the publication
batch_size: 500
batch_timeout: 0.5
sslmode: verify-full
```

- The server needs `wal_level = logical`. The slot and the publication are made when missing
  (`create_slot: false` stops that); a publication without `tables` is `FOR ALL TABLES`,
  which needs a superuser, and would also capture a PostgreSQL sink's own table in the same
  database.
- Each changed row reaches the blocks as a JSON object of its columns and `_mage_operation`
  (`insert`, `update` or `delete`), `_mage_schema`, `_mage_table`, `_mage_lsn`,
  `_mage_commit_time` and, for deletes, `_mage_deleted_at`, as MageML's source gives them.
  Integers and numerics are JSON numbers with every digit (a Python block reads a numeric
  with a fraction as a float), booleans, `json` and `jsonb` are JSON, arrays are JSON arrays,
  timestamps ISO 8601 text in UTC, `bytea` base64, and other types their PostgreSQL text.
- A delete has the key columns only, unless the table has `REPLICA IDENTITY FULL`. An update
  that changes the primary key is a delete of the old key, then the update. A large value an
  update did not change is not in the log; it is read from the table by key.
- The slot holds the position: once every sink took a batch, the end of the last
  transaction whose changes are all in it is confirmed to the server, so a restarted service
  continues after it, on any machine, and a transaction that was partly handled comes again.
  While the stream reads nothing of interest, the slot follows the server's log, so the
  server does not keep the log of other tables' changes for it.
- One slot is read by one connection, so the stream runs one instance. `start_lsn` sets
  where a new slot starts. `TRUNCATE` is not replicated; the service says so once.
- `snapshot: initial` copies the tables' rows first, then streams their changes, so a
  [mirror](#postgresql) starts with everything the tables hold. The slot is made before the
  copy and the copy reads one snapshot, so changes made while the rows are copied come after
  them, and a mirror (upserts by key) ends as the source is. Copied rows have
  `_mage_operation: snapshot` and the slot's position as `_mage_lsn`. The copy is done once:
  the pipeline's state keeps that it finished, with the tables named, and a copy cut short
  starts again. It runs on the engine (the Run tab and exported services).
- A named table renamed while the stream runs stays in the publication, but its changes come
  under the new name, which the stream does not read: the service log says so once. Name
  the table as it is now; a start that names a table that no longer exists stops and says
  which.
- A table added to `tables` later is added to the publication at the next start (with
  `create_slot: false` the stream stops and names the `ALTER PUBLICATION` to run), copied,
  then followed. The tables copied before are not copied again.
- A table taken out of `tables` is no longer read; named again later, it is copied again as
  it is then, so the changes made while it was out are not missed.
- Without `tables`, the stream reads its publication's tables. A table added to a
  publication that lists its tables (`ALTER PUBLICATION ... ADD TABLE`) is copied at the next
  start in the same way, and one taken out and added again is copied again. A publication
  `FOR ALL TABLES` copies nothing at a later start: a table made after it comes through
  the log from its first row.

### MySQL changes

The `mysql` source reads the binary log as a replica does, and gives the same messages as
the PostgreSQL source, so a [mirror](#postgresql), a history or a plain table takes either:

```yaml
connector_type: mysql
host: db.example.com
database: shop
user: replicator              # REPLICATION SLAVE, REPLICATION CLIENT, SELECT
password: "{{ env_var('MYSQL_PASSWORD') }}"
tables: [orders, audit.events] # a table of database, or database.table; none: all of database
snapshot: initial             # copy the tables first; never: changes only
batch_size: 1000
batch_timeout: 1.0
sslmode: verify-full          # disable, prefer (the default), require, verify-ca
```

- The server needs `log_bin`, `binlog_format=ROW`, `binlog_row_image=FULL` (an update
  carries the whole row), `binlog_row_metadata=FULL` (each change names its columns) and
  `binlog_transaction_compression=OFF`. Check connections says which one is missing.
- `verify-ca` needs `sslrootcert` (the CA's PEM file), whose certificates are then the only
  trusted roots, as with MySQL's own client; `verify-full` also trusts the public
  certificate authorities and checks the host name.
- Each changed row reaches the blocks as a JSON object of its columns and `_mage_operation`
  (`insert`, `update`, `delete`, or `snapshot` for copied rows), `_mage_schema` (the
  database), `_mage_table`, `_mage_binlog` (`file:offset`), `_mage_commit_time` (to the
  microsecond on MySQL 8) and, for deletes, `_mage_deleted_at`. Integers and floats are
  numbers, DECIMAL a number with every digit, DATE `2026-11-28`, DATETIME
  `2026-11-28T10:00:00.12`, TIMESTAMP in UTC with `+00:00`, TIME `-01:30:00`, YEAR and BIT
  numbers, ENUM and SET their names, JSON JSON, binary strings base64. A zero date is null.
  A copied row and the same row changed later read the same.
- An update that changes the primary key is a delete of the old key, then the update.
- The server keeps no reader's position, so the stream keeps it: once every sink took a
  transaction's changes, the transaction's end is saved in the stream's state
  (`mysql-binlog-position.json`), and a restart reads the log from there. With state in object
  storage (`MAGE_SERVICE_STATE_URL`), a restart on another machine continues too. A saved
  position the server has purged (`binlog_expire_logs_seconds`) stops the stream with the
  reason; delete the stream's state to copy the tables again.
- With `gtid_mode=ON` the GTIDs of the transactions handled are saved too, and a restart asks
  the server for the ones it lacks, so after a failover the new primary continues the
  stream. Connect through the cluster's endpoint (the saved position belongs to the host and
  port the stream names).
- `snapshot: initial` reads the log's position, then copies the tables in one consistent
  snapshot (no global lock, no RELOAD privilege), then reads changes from that position:
  changes made while the copy started come again, and a mirror's upserts by key make that
  harmless. Copied rows carry the starting position as `_mage_binlog`. A copy cut short
  starts again.
- When the log is quiet and the sinks took everything, the source says how far it is
  caught up (the server's clock, less a second), so a [history](#postgresql) moves on and
  lookups `as_of` a later time answer, as with PostgreSQL.
- A table added to `tables` later is copied at the next start, then the log is read on from
  the saved position, so its changes since come after the copy, as with the first copy. The
  saved position names the tables; the tables read before are not copied again.
- Without `tables`, every table of the database is read, a table made after the stream
  started too (from its first row).
- DDL is not replicated. New and changed columns come with the rows (each change names its
  columns). TRUNCATE, DROP TABLE, DROP DATABASE and renames of a table the stream reads are
  not: the service log says so when one happens, with what to do (truncate the destination
  too; add a renamed table's new name to `tables`).
- One reader keeps one position, so the stream runs one instance. It runs on the engine
  (the Run tab and exported services), not in MageML's Python executor.

### Files

The `object_storage` source reads the files that land in S3 (or an S3-compatible store),
Google Cloud Storage, Azure Blob Storage or a folder, each file once. Each row becomes a
message, a JSON object, so blocks get rows as they get messages:

```yaml
connector_type: object_storage
url: s3://landing/orders      # gs://, az://, file:///data/landing
pattern: "2026/*/*.csv"       # * stops at /, ** does not; default ** (every file)
format: auto                  # csv, jsonl, parquet, or auto by each file's extension
delimiter: ","                # CSV; tab for tab-separated
header: true                  # CSV; false names the columns column_1, column_2, ...
infer_types: true             # CSV; false keeps every value as text
start: earliest               # latest: only files that arrive after the first start
poll_seconds: 10              # how often the location is listed
settle_seconds: 5             # a file changed in the last 5 s waits
file_column: _file            # adds each row's file path under this key
delivery: exactly_once        # into PostgreSQL, Iceberg or Delta
endpoint_url: http://minio:9000  # S3-compatible stores
region: us-east-1
```

- Each file found gets the next number in the stream's file log, kept in its state
  (`file-source/` in the stream's folder, or under `MAGE_SERVICE_STATE_URL`), so a restart
  on this machine or another reads the same files in the same order and finds only new
  ones. Files found in one listing are read oldest first, by their time, then by path.
- A row's position is its file's number and its row, so a restart continues in the middle
  of a file: once every sink took a batch, the next row is saved. With
  `delivery: exactly_once` the next row commits with the rows, in one PostgreSQL
  transaction (`mageml_stream_positions`), in the Iceberg table's properties or in the Delta
  table's log, and the stream starts where the table says: through crashes, each row is
  written once. Into Kafka, files are at least once.
- CSV column types are inferred from the whole file (integers, floats, booleans, dates as
  text), so a column with a number in row 1 and text in row 9,000 is text in every row.
  JSON lines are read as they are; empty lines are skipped. Parquet columns keep their
  types; dates and timestamps become ISO 8601 text, decimals keep every digit.
- A file is read whole into memory, then sent in batches: split files of several GB.
- A file that cannot be read (a broken Parquet file, a CSV that does not parse, a file whose
  extension names no format under `format: auto`) stops the stream with the file's path.
  Fix or move the file and start again; files before it are not read again.
- A file changed after it was read is not read again: the log knows it by path.
- Run one replica of the service: the file log has one writer, as a MySQL position does.
- In the editor, the stream runs on the engine (the **Run** tab); `Execute pipeline` does
  not read files.

The [Files to PostgreSQL tutorial](../guides/streaming/tutorials/files-to-postgres.md) runs
this source on a folder, exactly once.

### PostgreSQL

A `postgres` sink takes MageML's PostgreSQL sink settings, and TLS:

```yaml
connector_type: postgres
host: db.example.com
database: shop
username: stream
password: "{{ env_var('PG_PASSWORD') }}"
schema: raw
table: orders
unique_constraints: [order_id]     # optional: upserts, so a replay writes nothing twice
unique_conflict_method: UPDATE     # or IGNORE (the default)
sslmode: verify-full               # disable, prefer, require, verify-ca, verify-full
sslrootcert: "{{ env_var('PG_CA') }}"   # a file, PEM, or base64 PEM
```

- Each batch is one transaction, committed before its messages are acknowledged.
- The batch goes to PostgreSQL with `COPY`, each value as the text the blocks wrote (an
  upsert stages it in a temporary table first), and PostgreSQL reads each value into its
  column: numbers keep every digit (`NUMERIC` for
  integers past 64 bits), objects and lists become `JSONB`. A value that does not fit its
  column stops the stream with PostgreSQL's reason instead of being cut.
- A missing table is made from the first batch, with MageML's column names (cleaned, lower
  case, SQL words such as `state` prefixed with `_`), so the same stream writes the same
  table from MageML and from a service. A new field adds a nullable column.
- With `unique_constraints`, a key that appears twice in one batch keeps its last message.

With `history`, the table keeps every version of each key (a type 2 slowly changing
dimension), for [temporal joins](../guides/streaming/introduction.md#temporal-joins) and
point-in-time queries:

```yaml
history:
  key: [id]                   # the columns of a row's key
  time: _mage_commit_time     # when a version starts: ISO 8601 text or Unix milliseconds
```

| id | price | valid_from | valid_to | _mage_deleted |
| --- | --- | --- | --- | --- |
| 1 | 10.5 | 2026-11-01 | 2026-11-02 | false |
| 1 | 11 | 2026-11-02 | 2026-11-03 | false |
| 1 | 12 | 2026-11-03 | | false |
| 2 | 3 | 2026-11-01 | 2026-11-04 | false |
| 2 | 3 | 2026-11-04 | | true |

- Each message is a version that starts at its `time` and ends where its key's next version
  starts; `valid_to` is null while it is current. A change capture delete is a version
  marked `_mage_deleted`.
- A unique index on the key and `valid_from` makes a replayed batch write nothing twice, and
  `valid_to` is set again for the batch's keys, so a change that arrives late lands in its
  place.
- The same transaction keeps how far the history is in `mageml_history_progress` (the table
  and its latest time), which temporal joins wait on. With a change capture source, changes
  come in commit order, so that time is exact.
- `history` takes no `unique_constraints`. Editor runs write the same versions.

With `mirror`, the table is kept as its source is, from [PostgreSQL changes](#postgresql-changes):

```yaml
table: "{_mage_table}"        # each source table's changes into a table of its name
mirror:
  key: [id]                   # or by table: {orders: [order_id], lines: [order_id, line]}
  deletes: delete             # or soft: the row stays, with _mage_deleted_at
```

- Rows upsert by the key; of a key's changes in one batch, the last wins. A replayed batch
  leaves the table as it was.
- A delete deletes the row; with `deletes: soft` it sets `_mage_deleted_at` to the
  change's commit time, and inserting the key again clears it.
- `_mage_operation`, `_mage_schema` and `_mage_table` are not columns; `_mage_lsn` (or
  `_mage_binlog` from MySQL) and `_mage_commit_time` are, so each row says which change
  wrote it.
- A table the sink makes, in mirror or history mode, gets `NUMERIC` for a number with a
  fraction (a `DOUBLE PRECISION` keeps about 15 digits), so DECIMAL and NUMERIC values copy
  exactly; a number with an exponent gets `DOUBLE PRECISION`.
- `{_mage_table}` and `{_mage_schema}` in `table` name each change's table. A table the
  sink makes gets a unique key; an existing table needs a unique index on the key, and the
  stream stops saying so when it has none.
- Mirror runs on the engine: the Run tab and exported services.

### ClickHouse

MageML's ClickHouse sink settings export as they are: the `io_config.yaml` profile gives the
connection (over HTTP, `CLICKHOUSE_INTERFACE: http` or `https`) and `config.table_name` the
table.

```yaml
connector_type: clickhouse
profile: warehouse
config:
  table_name: events
```

- Each batch is one insert of the messages as the blocks made them, so ClickHouse reads every
  number from its text: integers past 64 bits go into `Int256` columns exactly. A value that
  does not fit its column stops the stream with ClickHouse's reason.
- Inserts carry a deduplication token made of the batch's stream, partition and positions
  ([sink names](#how-a-stream-runs)): a batch written again is dropped by ClickHouse on
  replicated tables and on the tables the sink makes, after a restart too when the source is
  Kafka.
- A missing table is made from the first batch (MergeTree, nullable columns, objects and lists
  as JSON text), with MageML's column names; a new field adds a column.

`mirror` keeps a change capture source's tables ([PostgreSQL](#postgresql-changes) or
[MySQL](#mysql-changes)), as the PostgreSQL sink's mirror does:

```yaml
connector_type: clickhouse
profile: warehouse
config:
  table_name: "copy_{_mage_table}"   # each change into the table of its source table
mirror:
  key: {orders: [id], customers: [id]}
  deletes: delete
```

- A table the sink makes is a `ReplacingMergeTree(_mage_version, _mage_is_deleted)` ordered
  by the key: ClickHouse keeps each key's latest change and drops deleted keys when it
  merges. Read with `FINAL` (`SELECT * FROM copy_orders FINAL`) for one row per key and no
  deleted keys before a merge.
- `_mage_version` is the change's commit time in microseconds, 0 for copied rows: a change
  always beats a copy, also when the copy runs again. Of a key's changes in one batch, the
  last is written.
- Numbers with a fraction are `Decimal(76, 30)`, so DECIMAL and NUMERIC values copy exactly;
  the key's columns are not Nullable. Compare them with decimals, not floats: ClickHouse
  matches `price IN (2.5, 4)` against a float loosely; `price = toDecimal256('2.5', 30)`
  is exact.
- Only `deletes: delete`: ClickHouse replaces whole rows, and a PostgreSQL delete carries only
  the key, so a soft delete would lose the row's other columns.
- An existing table needs `_mage_version` and `_mage_is_deleted`; the sink says so when they
  are missing.

### Elasticsearch and OpenSearch

The `elasticsearch` and `opensearch` sinks write each batch through the bulk API, in requests
of up to 5,000 messages or 8 MB. A batch is confirmed once the cluster wrote every message.

```yaml
connector_type: opensearch
host: https://search.example.com
index_name: events
http_auth: "{{ env_var('OPENSEARCH_AUTH') }}"   # user:password, or @awsauth (the default)
_id: event_id
```

- Each message is the document, with its numbers as the blocks made them. With `_id`, the
  named field is the document id, so a batch written again replaces its documents instead
  of adding them.
- `_op_type` is `index` (the default), `create` (for data streams; a document that already
  exists counts as written) or `update` (the message's fields update the document).
  `_source: <key>` wraps each message under that key.
- Elasticsearch takes `api_key`. OpenSearch takes `http_auth`: `@awsauth` signs requests
  with the AWS credentials of the environment (`region` or `AWS_REGION`; `aws_service: aoss`
  for OpenSearch Serverless), `user:password` uses basic authentication.
- Secrets come from the environment: an `api_key` or a password written in the file stops
  the export. `ca_cert` is the PEM text (from an environment variable), not a file path;
  `verify_certs: false` turns off certificate checks.
- Busy (`429`) and server errors are retried. A document the index refuses, such as a value
  that does not fit its field's mapping, stops the stream with the cluster's reason.

### InfluxDB

The `influxdb` sink writes each batch to InfluxDB 2 as line protocol, in requests of up to
5,000 points or 8 MB, and confirms it once InfluxDB accepted every request.

```yaml
connector_type: influxdb
url: https://influx.example.com
token: "{{ env_var('INFLUX_TOKEN') }}"
org: analytics
bucket: events
measurement: orders
```

- A message is a point: `{"data": ..., "metadata": {"measurement", "time", "tags"}}`, or
  the message itself as its fields. A list's items and a scalar are `_value` fields.
- Integers keep every digit (past 64 bits they are written as text), lists and objects are
  JSON text, and nulls are left out; a message with no field left stops the stream.
- `time` is in milliseconds. Messages without one get the batch's time in nanoseconds plus
  their position, so messages with the same measurement and tags do not overwrite each other.
- The token comes from the environment: a token written in the file stops the export. Busy
  (`429`) and server errors are retried; a refused write stops the stream with the reason.

### Apache Iceberg

The `iceberg` sink appends to an Iceberg table through a REST catalog: Apache Polaris,
Lakekeeper, Nessie, Unity Catalog, the AWS Glue and S3 Tables endpoints, Cloudflare R2. Data
files are Parquet (Zstandard) on S3 and S3-compatible stores, Google Cloud Storage, Azure, or
local disk, with the credentials the catalog vends for the table or, without them, those of
the environment.

```yaml
connector_type: iceberg
catalog:
  type: rest
  uri: https://catalog.example.com/api/catalog
  warehouse: lake
  credential: "{{ env_var('ICEBERG_CREDENTIAL') }}"   # or token
table: analytics.orders
create_table: true                # create it from the first messages when missing
columns:                          # optional: types for create_table
  ts: timestamptz
partition_by: ["day(ts)", "bucket(16, customer_id)"]
```

- Each batch is written as data files when it arrives, one per partition it has rows in; a
  commit appends every batch ready since the last one, and a batch is confirmed when the
  commit with its files lands. A failed commit fails its batches, which are written again;
  files of a failed commit are never part of the table.
- Messages are JSON objects. Fields the table does not have are left out, columns a message
  does not have are null, and a list or object in a text column is its JSON text. A value
  that does not fit its column (text in a `long` column) stops the stream with the reason.
  Timestamps are ISO 8601 text.
- `create_table` makes the table from the first batch: integers as `long`, other numbers
  as `double`, booleans, the rest as `string`, in the order fields first appear; `columns`
  sets any of them (`long`, `int`, `double`, `float`, `string`, `boolean`, `date`,
  `timestamp`, `timestamptz`, `decimal(10, 2)`). `partition_by` takes columns and
  `year`, `month`, `day`, `hour`, `bucket(n, column)`, `truncate(n, column)`; unquoted in
  a YAML list, `bucket(16, id)` is read whole all the same.
- Each snapshot's summary names the stream (`mageml.stream`) and its batches
  (`mageml.batches`, partition and offsets).
- Every commit is a snapshot and a manifest: a commit every 5 seconds makes about 17,000 a
  day, and reads plan over every manifest. Size the stream's batches to commit about once a
  minute for a table others read. `expire_snapshots: {older_than: 1d, keep: 100}` expires
  old snapshots after commits (at-least-once delivery); compact files and manifests with
  your catalog's maintenance, Spark (`CALL system.rewrite_manifests`,
  `rewrite_data_files`, `remove_orphan_files`) or Trino (`ALTER TABLE ... EXECUTE
  optimize`), on a schedule.
- Credentials (`token`, `credential`, `s3.secret-access-key`, ...) come from the
  environment: written in the file, they stop the export. Services use REST catalogs; in the
  editor, the sink writes with pyiceberg and takes any catalog it loads.
- The engine has Iceberg only when a stream needs it (the `iceberg` feature, about 6 MB).
- `mage-service check-connections` loads the catalog and the table.

### Delta Lake

The `delta` sink appends to a Delta Lake table, on delta-rs: S3 and S3-compatible stores,
Google Cloud Storage, Azure, or a folder. Data files are Parquet.

```yaml
connector_type: delta
table: s3://lake/orders
storage_options:
  AWS_REGION: us-east-1
  AWS_ACCESS_KEY_ID: "{{ env_var('AWS_ACCESS_KEY_ID') }}"
  AWS_SECRET_ACCESS_KEY: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
create_table: true                # create it from the first messages when missing
columns:                          # optional: types for create_table
  amount: decimal(10, 2)
partition_by: [region]
```

- Each batch is written as data files when it arrives, one per partition it has rows in; a
  commit appends every batch ready since the last one, and a batch is confirmed when the
  commit with its files lands. A failed commit fails its batches, which are written again;
  files of a failed commit are never part of the table.
- A time column takes ISO 8601 text. For numbers, such as the Kafka source's
  `metadata.time` in milliseconds, say what they count: `timestamp_unit: ms` (`s`, `ms`,
  `us` or `ns`). Without it, a number in a time column is refused, since nothing in it says
  its unit. The Iceberg sink has the same setting.
- Messages are JSON objects, read as the Iceberg sink reads them: fields the table does not
  have are left out, columns a message does not have are null, a list or object in a text
  column is its JSON text, and a value that does not fit its column stops the stream with
  the reason.
- `create_table` makes the table from the first batch: integers as `long`, other numbers
  as `double`, booleans, the rest as `string`, in the order fields first appear; `columns`
  sets any of them (`long`, `int`, `short`, `double`, `float`, `string`, `boolean`, `date`,
  `timestamp`, `binary`, `decimal(10, 2)`). `partition_by` takes column names: Delta
  partitions by a column's values, so `day(ts)` is refused; write the day as a field.
- Each commit's info names the stream (`mageml.stream`) and its batches (`mageml.batches`).
- Every commit is a version in the table's log; the sink writes a checkpoint every
  `delta.checkpointInterval` versions (100 when the table does not set it). Compact small files and vacuum old ones with `OPTIMIZE` and `VACUUM` (Spark,
  Databricks, or delta-rs) on a schedule.
- Storage credentials (`storage_options` keys with `KEY`, `SECRET`, `TOKEN`, `PASSWORD`,
  `CREDENTIAL`) come from the environment: written in the file, they stop the export.
- The installed engine (`mage-ml[services]`) has Delta Lake; an exported service's engine has it when one of its streams writes to Delta Lake (the `delta` feature).
- `mage-service check-connections` loads the table and reports its version and columns.

### Object storage

An `object_storage` sink writes each batch as one object, Parquet or JSON lines, on Amazon
S3 and S3-compatible stores (MinIO, Cloudflare R2, IBM COS with HMAC keys), Google Cloud
Storage, Azure Blob Storage, or local disk. MageML's `amazon_s3` and `google_cloud_storage`
sinks export to it with their settings.

```yaml
connector_type: object_storage
url: s3://lake/orders          # gs://bucket/prefix, abfs://container@account.dfs.core.windows.net/prefix, file:///path
format: parquet                # or jsonl
date_partition_format: "dt=%Y-%m-%d"
buffer_size_mb: 16             # optional: larger batches, so larger objects
buffer_timeout_seconds: 60
```

- A batch's messages are acknowledged once its object is written. Objects are named
  `<stream>-p<partition>-<first>-<last>` ([sink names](#how-a-stream-runs)): a batch
  written again replaces its object, after a restart too when the source is Kafka; with
  other sources each run writes objects of its own.
- `buffer_size_mb` and `buffer_timeout_seconds` set the stream's batch size and wait, so an
  object holds what MageML's buffer held; MageML's buffered sinks acknowledged before
  writing, services after. A webhook stream ignores them, as its callers wait.
- Parquet keeps values exact: the schema comes from each batch, integers past 64 bits are
  stored as decimals, and a nested one stops the stream instead of losing digits (write
  `jsonl` for such data). JSON lines keep every value byte for byte. CSV is refused: it has
  no types.
- Credentials come from the environment, as each cloud's tools read them: AWS keys or roles,
  `AWS_ENDPOINT_URL` for S3-compatible stores; Google application default credentials;
  Azure's `AZURE_STORAGE_ACCOUNT_NAME` with a key, a service principal or a managed identity.

### HTTP and Feast sinks

An `http` sink posts each batch to a URL, as a JSON array (or JSON lines with
`format: ndjson`), with `Idempotency-Key: <stream>:<partition>:<first>-<last>`, the same on
every retry of the batch ([sink names](#how-a-stream-runs)). A `feast` sink pushes each batch's rows, JSON objects, to a Feast
feature server's push source.

```yaml
connector_type: http
url: https://hooks.example.com/orders
format: json
timeout_seconds: 10
headers:
  Authorization: "Bearer {{ env_var('HOOK_TOKEN') }}"
```

```yaml
connector_type: feast
url: "{{ env_var('FEAST_URL') }}"
push_source_name: driver_stats_push
to: online                 # online, offline or online_and_offline
```

- A batch counts as written only on a `2xx` answer. Network errors and `408`, `429`, `5xx`
  answers are retried; other answers stop the stream with the receiver's reason, keeping its
  position. Feast answers `500` for a row it cannot write, so a Feast sink tries a `500` three
  times and then stops the stream with Feast's reason.
- Requests never follow redirects, verify TLS, and never go to loopback, private, link-local
  or cloud metadata addresses, checked on the addresses the client connects to. A sink inside
  your own network sets `allow_private: true`.
- Feast online pushes are upserts by entity and event time, so a batch replayed after a crash
  writes the same values again; offline pushes append, so a replay can add rows twice there.
- Values are sent exactly as the blocks made them: large integers keep every digit.
- Headers whose names look like credentials (`Authorization`, tokens, keys) must be
  `env_var()` references.

### Python sources and sinks

A source block written in Python (`@streaming_source`) runs in a Python worker of its own,
as MageML runs it: its `batch_read`, `read` or `read_async` on a thread, the messages its
handler gets passed to the engine, which batches them as any source's. Such a source keeps
its own place (a consumer group, a cursor it saves); what the worker handed on counts as
read, as in MageML. A source that stops or fails is started again.

Sinks the engine has no connector for run as MageML's own sink classes: BigQuery,
Snowflake, Redshift, DuckDB and Trino (through `mage_ai.io`, as `generic_io`),
Oracle, and sinks written in Python (`@streaming_sink`). Each runs in a Python worker of its
own, which keeps the sink and its connection between batches; the engine hands it each
batch as the list of messages Python sinks take, and the stream's positions move on once
the worker answers. A batch that fails is written again, with the sink made again; a sink
that cannot start (bad settings, a missing driver) stops the stream with the reason.

For `generic_io` sinks the export puts the sink's `io_config.yaml` profile in its settings,
only that profile, with `env_var()` kept as references the service fills in; a secret
written as a value in the profile, or in the sink's settings, stops the export. The
service's Python needs the sink's driver (`snowflake-connector-python`, `duckdb`, ...):
list it in the project's `requirements.txt`.

### Amplitude sink

An `amplitude` sink sends each batch's rows to an Amplitude project with the Batch Event
Upload API, as events, or with `user_properties: true` as user properties.

```yaml
connector_type: amplitude
api_key: "{{ env_var('AMPLITUDE_API_KEY') }}"
region: US                       # or EU
event_type: Order Completed      # unless rows have an event_type
columns:                         # the row's columns for Amplitude's fields
  user_id: customer_id
  time: ordered_at
key_columns: [order_id]          # what makes an event the same event
```

- Each row is one event: `user_id` or `device_id`, the event type, and `time` (ISO 8601, or
  epoch seconds or milliseconds). Amplitude's event fields (`session_id`, `country`,
  `revenue`, ...) stay; every other column becomes an event property.
- Each event has an `insert_id`: the row's, else a SHA-256 of `key_columns`, else of the
  event. Amplitude drops an `insert_id` it took in the last 7 days, so a batch replayed
  after a crash, however it is batched, adds nothing twice.
- Requests carry up to 2,000 events; a `413` splits one. A `429` waits 15 seconds, as
  Amplitude asks, then the batch is retried; server errors are retried.
- A row without an id or an event type, an event Amplitude refuses (`400`, with the field
  and the first event at fault), a wrong API key or region, and users over Amplitude's
  daily quota stop the stream, keeping its position.
- `min_id_length` lowers Amplitude's 5-character minimum for ids; `url` and
  `allow_private: true` send to a proxy or `mage examples amplitude-server`.
- Running the block in the editor checks the API key without sending an event.
