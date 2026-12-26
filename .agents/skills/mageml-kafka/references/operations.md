# Running Kafka streams: throughput, lag and failures

## Throughput

| Setting | Effect |
| --- | --- |
| `batch_size` | Messages per batch: larger batches cost less per message, wait longer |
| `timeout_ms` | How long a poll waits before a smaller batch runs |
| `max_partition_fetch_bytes` | Bytes per partition per fetch (1 MB): with 5 KB messages, at most about 200 per partition per batch; raise it with `batch_size` |
| Partitions and `executor_count` | One instance per partition at most; more partitions allow more instances |
| The transformer | A `pl.DataFrame` Python block or a Rust block is the fastest per message |

Memory per instance grows with `max_partition_fetch_bytes` times the partitions it reads.
MageML's measurements (a laptop, one partition, 120-byte messages, batches of 5,000): Kafka
through a Python block to Kafka about 490,000 to 590,000 messages a second, 694,000 with a
`pl.DataFrame` block, 900,000 with a Rust block; into PostgreSQL about 206,000.

| Goal | Settings |
| --- | --- |
| Low latency | `batch_size: 10`, `timeout_ms: 100` |
| High volume | `batch_size: 1000` or more, `max_partition_fetch_bytes: 10485760`, `timeout_ms: 1000`, more partitions and instances |

## Watching

- The service API: `GET /v1/streams` (token in `.mage/run/<service>/token` locally) gives
  each partition's acknowledged offset and lag, messages in and out, dead letters, late
  messages and the last error; `/metrics` exports them for Prometheus.
- The Run tab shows rates, lag over the last minute and each block's time per batch.
- From Kafka itself:

  ```bash
  kafka-consumer-groups.sh --bootstrap-server <broker> --describe --group orders-clean
  kafka-get-offsets.sh --bootstrap-server <broker> --topic orders_clean
  ```

  Count transactional output with a consumer that reads `--isolation-level read_committed`:
  offsets also count aborted records and transaction markers.

## When things fail

| Failure | What happens |
| --- | --- |
| A block raises on some messages | With a dead-letter sink they go there (`mage-error` header) and the rest flows on |
| A block doesn't load | The batch is retried (3 times), then the stream stops at its position |
| Blocks refuse 100 messages in a row | The stream stops; `stop_after_refused` on the dead-letter sink sets the number |
| A sink write fails | Retried; the offset doesn't move until it succeeds |
| A broker restarts | The stream pauses and continues; after a graceful stop nothing repeats |
| A broker is down longer than the session timeout (45 s) | Partitions are reassigned when it returns; uncommitted batches are read again (at least once) |
| The service is killed | At least once: the uncommitted batches repeat. Exactly once: nothing repeats, after the broker aborts the open transaction |
| Message too large, authorization or authentication refused | The stream stops at once with the reason (not retried) |

librdkafka's warnings and errors are in the service log as `Kafka source, librdkafka ...` and
`Kafka sink, librdkafka ...` lines.

## Rebalances and scaling out

Adding an instance moves partitions; each partition's offsets move with it. A stream with
windows or keyed state needs `MAGE_SERVICE_STATE_URL` (an object store) so the instance that
takes a partition finds its state. A savepoint (`mageml-stream-pipeline`) carries state and
offsets to a new version.
