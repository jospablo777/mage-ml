---
name: mageml-operate-stream
description: Keeps streams healthy when they lag, repeat, drop or stop, with positions, dead letters and savepoints. Use when a stream falls behind, writes duplicates, rejects messages, or must restart from a point.
---

# Operate a stream

A stream moves its source position only after every sink took the batch: at least once by
default, exactly once for some sink sets. Operating one is reading its state, then acting
on positions, dead letters and instances. Building one: `mageml-stream-pipeline` (its
`references/running.md` details runtimes, scaling and savepoints).

## Use another skill when

| The task | Skill |
| --- | --- |
| Build the stream, its blocks, windows and sinks | `mageml-stream-pipeline` |
| Kafka offsets, groups and security | `mageml-kafka` |
| The service the stream runs in: deploy, scale, roll back | `mageml-operate-service` |
| A slot or log on the source database | `mageml-cdc`, `mageml-postgres` |
| Rows the stream already wrote wrong | `mageml-repair-data` |
| Alerts on lag or a stopped stream | `mageml-monitor-and-alert` |

## Read its state

```bash
# A stream started here with `mage service run <service>`: its address and token.
SERVICE=http://127.0.0.1:6790
TOKEN=$(cat <project>/.mage/run/<service>/token)
# A deployed service: its own address, and the MAGE_SERVICE_TOKEN it was started with.
curl -H "Authorization: Bearer $TOKEN" "$SERVICE/v1/streams"
```

Per stream: `messages_in`, `messages_out`, `dead_lettered_messages`, each partition's
acknowledged offset and lag, `last_error` with `last_error_at` (it stays after a recovery:
compare the time), late messages and the last minute's rate;
`/metrics` has the same for Prometheus. In MageML: the editor's **Run** and **Dead
letters** tabs, and the trigger's runs.

## By symptom

| Symptom | Look at | Do |
| --- | --- | --- |
| Lag grows | Rate against `messages_in`; the slowest block | Raise `executor_count` up to the partition count; `batch_size` and `timeout_ms` for throughput; a Polars or Rust transformer (`mageml-optimize-pipeline`) |
| Lag on one partition only | That partition's lag | A hot key: spread keys, or accept it; more instances don't help one partition |
| Duplicates downstream | The sinks and the delivery mode | At least once repeats after a kill: make sinks upsert by a key, or use `delivery: exactly_once` where the sinks allow it (`mageml-kafka`) |
| Messages missing | `dead_lettered_messages`, the dead-letter sink | A block failed on them; fix it, then replay (below) |
| Stopped, `last_error` set | The error; the engine's log (`mage service logs <name> --engine`) | A missing environment variable or credential stops it at start, naming it |
| Stopped, "the blocks refused 100 messages in a row" | The last error, and the change deployed last | Fix the block and start again; the batch it stopped at was not lost. The ones before it are in the dead letters: replay them |
| Kafka's tools show the whole topic as lag | The delivery mode and the sink | Normal for `exactly_once` into PostgreSQL, Iceberg or Delta: positions live with the table. Use the lag in `/v1/streams` |
| Paused while the broker is down | The broker | It continues where it was when the broker returns |

## Dead letters

With a sink marked `dead_letter: true`, a message a block fails on goes there with its error
instead of stopping the stream. In the editor's **Dead letters** tab (Kafka and NATS
JetStream), read without moving anything, then:

1. **Open as sample** and **Run on sample**: see the failure again on the very messages.
2. Fix the block.
3. **Replay to** the source's topic or subject: the messages go back as they were received.
   It writes to production, so the tab asks for its name to confirm.

## Positions, restarts, new versions

| Need | Do |
| --- | --- |
| Restart where it was | Stop gracefully and start: it continues from the committed position |
| Read a topic again from the start | A new `consumer_group` with `auto_offset_reset: earliest`: the old group's offsets stay |
| Deploy a new version with its state | A savepoint (`POST /v1/streams/<pipeline>/savepoints`, or the deploy's `--savepoint`), then `MAGE_SERVICE_START_FROM_SAVEPOINT=<name>` |
| Backfill from history, then go live | A bounded run (`stop_at: end`), then the same pipeline without it |
| Change a threshold without a restart | A broadcast value (`PUT .../broadcast/<name>`) |

## Done when

| Claim | Evidence |
| --- | --- |
| The state was read before acting | The stream's status (lag, `messages_in`, `dead_lettered_messages`, `last_error`) is quoted, not assumed |
| The symptom is gone | Lag falls or holds steady, or the stream runs again with `last_error` empty |
| No message was lost | Counts of the source range and of the sinks plus dead letters agree |
| Dead letters are handled | Each was fixed and replayed, or left on purpose with the reason written down |
| Positions moved on purpose | Any new consumer group, reset or savepoint was chosen, and what it rereads was known first |
| It will be noticed next time | An alert on lag and on the stream stopping exists |

## Gotchas

- **Development runs on queues steal messages**: RabbitMQ, SQS, Pub/Sub, ActiveMQ and IBM MQ
  have no position to fork; Kafka, PostgreSQL slots and NATS get development copies.
- **A PostgreSQL slot of a stopped stream keeps WAL** until the disk fills: drop slots no
  longer used (`mageml-postgres`).
- **Windows and keyed state live per instance** unless `MAGE_SERVICE_STATE_URL` puts them
  in object storage; scale instances with it set.
- **`offset` on a Kafka source** applies only when the group has nothing committed: to read
  from it again, use a new group.
