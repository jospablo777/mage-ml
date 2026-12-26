---
name: mageml-kafka
description: Connects MageML to Kafka (Confluent, Event Hubs, Event Streams, Redpanda) to read and write topics. Use when a stream reads or writes Kafka, consumers lag or repeat, offsets need resetting, or output must be exactly once.
---

# Kafka in MageML

Kafka is MageML's main stream source and sink. The Rust engine reads and writes it with
librdkafka in the Run tab, triggered runs and exported services. Where Kafka appears:

| Use | How |
| --- | --- |
| Read a topic, transform, write anywhere | Streaming pipeline with a `kafka` source (`mageml-stream-pipeline`) |
| Write to a topic | `kafka` sink in a stream; `kafka` destination of an integration pipeline |
| Database changes into Kafka | `postgres` or `mysql` change source to a `kafka` sink (`mage examples stream cdc`) |
| Failed messages | A `kafka` sink with `dead_letter: true` |
| Amplitude events | Amplitude's Confluent destination into a topic (`mageml-amplitude`) |

There is no batch Kafka client in Python blocks; read topics with a stream, bounded with
`stop_at` when you want a range (below).

## Use another skill when

| The task | Skill |
| --- | --- |
| The stream's blocks, windows, state and dead letters | `mageml-stream-pipeline` |
| A stream that lags, repeats, drops or stopped | `mageml-operate-stream` |
| IBM Event Streams specifics | `mageml-ibm-cloud` |
| Database changes as a stream | `mageml-cdc` |
| Run the stream as its own service | `mageml-export-service`, `mageml-operate-service` |
| Streams on a Spark cluster | `mageml-spark` |

## Source

```yaml
# data_loaders/orders.yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"   # host:port[,host:port]
topic: orders                    # or topics: [a, b]
consumer_group: orders-clean     # the position lives here: one group per pipeline
auto_offset_reset: earliest      # a new group reads the whole topic; latest: only new messages
batch_size: 500                  # messages per batch
timeout_ms: 500                  # a smaller batch runs after this long
include_metadata: false          # true: {"data": ..., "metadata": {key, partition, offset, time, topic}}
```

- Offsets are committed only after every sink took the batch (at least once).
- Development runs (Run tab, `mage service run`) read with the group
  `<consumer_group>-dev-<user>`, so production's offsets never move; `mage run` and
  triggers use the group itself.
- One instance reads each partition; `executor_count` (or service replicas) above the
  partition count sits idle.
- Formats: JSON by default; `serde_config: {serialization_method: RAW_VALUE}` for bytes,
  `AVRO` with a Confluent schema registry, `PROTOBUF` with `schema_classpath`
  ([references/formats.md](references/formats.md)).

## Sink

```yaml
# data_exporters/orders_clean.yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders_clean
key: order_id                    # the field that is the message's key (a.b when nested)
librdkafka:                      # any librdkafka producer setting
  compression.type: zstd         # lz4 by default
```

- The producer is idempotent with `acks=all`: a broker retry doesn't duplicate.
- **After a block, set `key`**: a block's results don't keep the key of the message they came
  from, and without one Kafka spreads them over the partitions, so consumers lose the order
  per key. Log compaction needs a key too.
- A message `{"data": ..., "metadata": {"dest_topic": ..., "key": ..., "time": ...}}` goes
  to `dest_topic` with that key and timestamp. If your messages have a field `data` of their
  own, set `envelope: false`, or the fields around it are not written.

## Connecting securely

```yaml
security_protocol: SASL_SSL
sasl_config:
  mechanism: SCRAM-SHA-512        # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER
  username: "{{ env_var('KAFKA_USER') }}"
  password: "{{ env_var('KAFKA_PASSWORD') }}"
ssl_config:
  cafile: /etc/kafka/ca.pem       # a private CA; omit for public CAs
```

OAuth, client certificates, Confluent Cloud, Azure Event Hubs, IBM Event Streams and
Redpanda: [references/connect.md](references/connect.md). Keep credentials in environment
variables or MageML secrets; exporting a service image stops on a password written in the
file.

## Exactly once

`delivery: exactly_once` on the source makes the outputs and the source's offsets commit
together, so each message's output appears once through crashes, restarts and rebalances:

| Sinks (dead letters included) | Committed with the offsets |
| --- | --- |
| All Kafka, on the source's cluster | One Kafka transaction; consumers read with `isolation.level=read_committed` |
| All PostgreSQL, one database and user | One PostgreSQL transaction; offsets in `mageml_stream_positions` |
| One Iceberg or one Delta table, no dead letters | The table commit holds the offsets |

Anything else is refused at export, naming the sink. With PostgreSQL, Iceberg and Delta sinks
the group has no offsets, so `kafka-consumer-groups.sh` shows the whole topic as lag: read
the lag from `GET /v1/streams`. Checked here: 900 orders through a
Kafka to Kafka stream with the engine killed (SIGKILL) mid-batch, read with
`read_committed`: 873 clean and 27 dead letters, each order once. After such a kill, the
restarted stream waits for the broker to abort the killed producer's open transaction (up to
its transaction timeout) before new output shows.

## Reading a range, and moving offsets

- `stop_at: end` reads every partition up to where it ended at the start, then finishes;
  `stop_at: <epoch ms>` stops at a time. The group's offsets stop at the bound, so a live run
  continues from there. Use it to backfill or rebuild state from history.
- `offset: {type: beginning | end | int | timestamp, value: ..., partitions: [...]}` starts
  the listed partitions there while the group has nothing committed for them; to start over
  later, use a new `consumer_group` (and know it reads everything with `earliest`).
- Look at a group from the broker:
  `kafka-consumer-groups.sh --bootstrap-server <broker> --describe --group orders-clean`.

Throughput, lag and failure behavior: [references/operations.md](references/operations.md).

## Try it locally

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.0
export KAFKA_BOOTSTRAP=localhost:9092
mage examples stream orders <project>
mage examples generate orders --count 500
mage service new orders-svc --pipelines orders_stream
mage service run orders-svc
```

## Done when

| Claim | Evidence |
| --- | --- |
| The source and sink connect | **Check connections** on the Run tab passes, or `mage service check <service>` reports nothing that would stop it |
| The connection is secured | The source and sink set `security_protocol` with SASL or TLS, and their secrets come from `env_var` |
| Messages flow end to end | Messages produced to the source topic (`mage examples generate`, or your own) appear in the sink topic, with the same count |
| Repeats don't double | Sinks are keyed, or the stream is `delivery: exactly_once` |
| It resumes | Stopped and started, the consumer group continues from its committed offsets |
| A new group won't reread by surprise | The `consumer_group` and `auto_offset_reset` are deliberate, and **Check connections** showed how much it will read |

## Gotchas

- **`it was built without Kafka; build it with the kafka feature`**: the engine wheel
  (`mage-ml[streaming,services]`) has Kafka; a source build needs `--features kafka`.
- **`UnknownTopicOrPartition`** when the source starts before its topic exists: the stream
  retries and reads once the topic appears; a sink's missing topic is created if the broker
  allows it.
- **`api_version: 0.10.2`** (the old default) fails against Kafka 4; leave `api_version` unset.
- **A recreated topic with `auto_offset_reset: latest`** silently skips what was written
  before the stream came back: use `earliest`.
- **A restart after a kill waits 45 seconds** for the group to drop the old member: set
  `MAGE_SERVICE_INSTANCE_ID` to a name that stays the same (one per instance).
- **`Fatal transaction error ... fenced`** with one instance only: a stop took longer than the
  transaction timeout. Make batches smaller, or raise `transaction.timeout.ms`.
- **`MessageSizeTooLarge`** stops the stream (not retried): raise the topic's
  `max.message.bytes` and the source's `max_partition_fetch_bytes`, or send smaller messages.
- **Authorization errors** (`TopicAuthorizationFailed`, `GroupAuthorizationFailed`,
  `SaslAuthenticationFailed`) stop the stream at once: fix the ACLs or credentials.
