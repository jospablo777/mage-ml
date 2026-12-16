# Stream connectors: guarantees and message shapes

Every stream is at least once: a batch is acknowledged only after its sinks wrote it, so a
crash repeats the batches in flight and never loses one. Choose sinks that absorb repeats, or
exactly-once delivery from Kafka (`mageml-kafka`). Each connector's settings:
https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/stream-services.md

## Sources

| `connector_type` | Acknowledged | Instances |
| --- | --- | --- |
| `kafka` (also Azure Event Hubs, IBM Event Streams, Confluent, Redpanda) | Offsets committed after the sinks | One per partition |
| `webhook` | `200` answered after the sinks; `Idempotency-Key` dedupes | Any |
| `rabbitmq`, `nats_js`, `ibm_mq`, `activemq`, `amazon_sqs`, `google_cloud_pubsub` | Acked or deleted after the sinks | Competing consumers |
| `postgres` (logical replication), `mysql` (binary log), `mongodb` (change streams) | The log position, saved after the sinks | One |
| `kinesis`, `influxdb`, `object_storage` (new files in a folder or bucket) | Position saved in the stream's state | One |
| A Python class (`@streaming_source`) | As it implements | One |

## Sinks, and how they absorb a repeated batch

| `connector_type` | Repeats absorbed by |
| --- | --- |
| `postgres`, `mysql`, `mssql` | Upserts: `unique_constraints` and `unique_conflict_method: UPDATE` |
| `kafka` | Idempotent producer; message keys for downstream compaction |
| `clickhouse` | Insert tokens |
| `elasticsearch`, `opensearch` | The same `_id` replaces the document |
| `iceberg`, `delta` | Exactly once from Kafka (positions in the table) |
| `object_storage`, `amazon_s3`, `google_cloud_storage` | The same object name |
| `nats_js` | Message ids within the stream's duplicate window |
| `http`, `feast` | `Idempotency-Key`; Feast online pushes are upserts |
| `amplitude` | Each event's `insert_id` (`mageml-amplitude`) |
| `rabbitmq`, `ibm_mq`, `activemq`, `kinesis`, `google_cloud_pubsub` | Not absorbed: consumers dedupe |
| `bigquery`, `snowflake`, `redshift`, `duckdb`, `trino`, `oracledb`, `@streaming_sink` | Not absorbed; each runs in a Python worker of its own |
| `dummy` | Prints each message |

## What blocks receive

| Source and settings | A block gets |
| --- | --- |
| JSON messages (default) | Each message's JSON value |
| `serde_config: {serialization_method: RAW_VALUE}` | The bytes |
| Kafka `AVRO` (schema registry) or `PROTOBUF` | JSON decoded from the schema |
| Kafka with `include_metadata: true` | `{"data": <value>, "metadata": {"key", "partition", "offset", "time", "topic"}}` |
| `postgres` changes | The row, with `_mage_operation`, `_mage_schema`, `_mage_table`, `_mage_lsn`, `_mage_commit_time` |
| `google_cloud_pubsub`, `azure_event_hub` | `{"data": <body as text>}` (Pub/Sub adds `metadata.attributes`) |

A message `{"data": ..., "metadata": {...}}` reaching a sink: Kafka writes `data` to
`metadata.dest_topic` (else the sink's topic) with `metadata.key` and `metadata.time`; queues
write `data` with the metadata as headers; database sinks write `data`'s columns and a
`metadata` column.
