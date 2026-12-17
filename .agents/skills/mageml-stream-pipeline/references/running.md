# Running and operating streams

## Where a stream runs

| How | Positions | Use |
| --- | --- | --- |
| Editor, **Run on sample** | None: a sample file | Writing blocks |
| Editor, **Run** tab | Development: Kafka group `<group>-dev-<user>`, PostgreSQL slot `<slot>_dev_<user>`, NATS consumer `<name>-dev-<user>` | Trying the stream on real data |
| `mage service run <service>` | Development, as the Run tab | Trying the exported service here |
| `mage run <project> <pipeline>` | Production | Runs on the engine until stopped |
| A trigger | Production | Production on the server; runs from `.mage/triggers/<pipeline>/<slot>/` |
| A deployed service (`mage service deploy`) | Production | Production without the server |

Every engine run first checks the blocks' environment variables and stops naming any that
is missing. Queues (RabbitMQ, SQS, ActiveMQ, Pub/Sub, IBM MQ) have no position to fork: a
development run takes messages away from production consumers.

## A service, step by step

```bash
mage service new orders-svc --pipelines orders_stream
mage service check orders-svc        # what would stop it; the environment variables it needs
mage service run orders-svc          # here; prints where its API token is
```

`mage service run` serves an HTTP API (port 6790 by default) with the stream's state:

```bash
TOKEN=$(cat <project>/.mage/run/orders-svc/token)
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:6790/v1/streams
```

It reports, per stream: `messages_in`, `messages_out`, `dead_lettered_messages`, the
acknowledged offset and the lag of each partition, `last_error`, `late` messages, and the
rate over the last minute. `/metrics` has the same for Prometheus. Deploying it:
`mageml-export-service`.

## Scaling

- `executor_count: N` in the pipeline's `metadata.yaml` runs N instances; Kafka spreads
  partitions over them (one partition is read by one instance at a time), so more instances
  than partitions sit idle.
- Competing-consumer sources (RabbitMQ, NATS, SQS, Pub/Sub, IBM MQ, ActiveMQ) share messages
  between any number of instances.
- A stream with windows or keyed state keeps it per instance on its data volume, unless
  `MAGE_SERVICE_STATE_URL` (`s3://bucket/prefix`, `gs://`, `az://`, `file:///path`) puts it in
  an object store, so an instance that takes a partition finds its state.
- `batch_size` and `timeout_ms` on the source trade latency for throughput; a Polars
  transformer (`messages: pl.DataFrame`) or a Rust block is the fastest per message.

## Restarts, savepoints and bounded runs

- A graceful stop commits what the sinks took; a restart continues there. A killed run reads
  again the batches it had not committed (at least once).
- **Savepoints** keep a Kafka stream's state with its offsets, to deploy a new version from
  or roll back to: `mage-service savepoint <name>` on a stopped service, or
  `POST /v1/streams/<pipeline>/savepoints` on a running one, then start with
  `MAGE_SERVICE_START_FROM_SAVEPOINT=<name>`.
- **Bounded runs**: `stop_at: end` (or a time in epoch milliseconds) on a Kafka source reads
  up to the bound and finishes. Run the same pipeline over history to backfill a table, then
  live without `stop_at`.

## Broadcast values

Thresholds, rules and flags that change while the stream runs, without a restart:

```bash
SERVICE=http://127.0.0.1:6790        # or the deployed service's address
curl -X PUT -H "Authorization: Bearer $TOKEN" \
  "$SERVICE/v1/streams/payments/broadcast/fraud_threshold" -d '{"value": 0.92, "by": "ana"}'
```

Python blocks read `kwargs['broadcast'].get('fraud_threshold', 0.9)`; each batch runs with
the values it started with, every version is kept (`.../broadcast/<name>/history`).

## Which runtime

`MAGE_STREAM_RUNTIME` on the server: `auto` (default; the engine, or MageML's Python
executor for a pipeline the engine can't run, with the reason in the log), `engine` (fail
such runs instead), `python`. The Python executor ignores `event_time`, and runs no windows,
patterns or lookups: those are the engine's.
