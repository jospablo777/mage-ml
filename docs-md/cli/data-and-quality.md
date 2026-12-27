# Data and quality

*Development data, example datasets, data contracts and monitors.*

Development data, example datasets, data contracts and monitors.

| Command | What it does |
| --- | --- |
| [`mage contract-check`](#mage-contract-check) | Check a block's stored output against its data contract. Exits with 1 when the output breaks it, 2 when the check cannot run. |
| [`mage contract-compat`](#mage-contract-compat) | Compare a contract with its version at a git revision: the changes, which ones break what readers rely on, and whether the version number fits. Exits with 1 when a breaking change keeps the major version or a change keeps the version, 2 when the comparison cannot run. |
| [`mage contract-draft`](#mage-contract-draft) | Draft a data contract from a block's stored output (run the block first): its columns, types and which columns have no missing values. Add ranges, allowed values and unique keys, then set the contract in the block's settings. |
| [`mage data sample`](#mage-data-sample) | Copies a masked sample of production tables to `.mage/dev_data/<name>/`. |
| [`mage examples amplitude-kafka`](#mage-examples-amplitude-kafka) | Write events to a Kafka topic as Amplitude's Confluent Kafka REST destination does: each event as JSON, keyed by user_id. |
| [`mage examples amplitude-server`](#mage-examples-amplitude-server) | Run a local Amplitude with a demo music app's events, for the Amplitude tutorials: the Export, Dashboard REST, Taxonomy, Annotations and Cohorts APIs, and the Batch Event Upload API that takes events and user properties, without an account. |
| [`mage examples amplitude-webhook`](#mage-examples-amplitude-webhook) | Send events to a stream as Amplitude's Webhook destination does: one event per request, in Amplitude's event format, some sent again. |
| [`mage examples generate`](#mage-examples-generate) | Send synthetic messages to a stream example's source. |
| [`mage examples retail`](#mage-examples-retail) | Write a shop's customers and a year of orders into `<project>/data/shop` as Parquet, for the retail tutorials in Python, R, Rust and SQL. |
| [`mage examples stream`](#mage-examples-stream) | Write a stream example into a project: its pipeline, files and a sample. |
| [`mage examples streams`](#mage-examples-streams) | The stream examples there are, and what each teaches. |
| [`mage monitor-silence`](#mage-monitor-silence) | Silence a monitor's notifications for a while, a known failure being worked on. Its checks still run and fail_block still fails the block. |
| [`mage monitor-status`](#mage-monitor-status) | Show a monitor's checks for the latest pipeline runs it watched. |

## mage contract-check

Check a block's stored output against its data contract. Exits with 1 when the output breaks it, 2 when the check cannot run.

```text
mage contract-check [OPTIONS] PROJECT_PATH PIPELINE_UUID BLOCK_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `BLOCK_UUID` | uuid of the block with a contract. (required) |
| `--partition` | a pipeline run's execution partition; the notebook output by default. |

## mage contract-compat

Compare a contract with its version at a git revision: the changes, which ones break what readers rely on, and whether the version number fits. Exits with 1 when a breaking change keeps the major version or a change keeps the version, 2 when the comparison cannot run.

```text
mage contract-compat [OPTIONS] PROJECT_PATH NAME
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `NAME` | name of the contract (`contracts/<name>.yaml`). (required) |
| `--base` | the git revision to compare with, such as origin/main in CI. (default `HEAD`) |

## mage contract-draft

Draft a data contract from a block's stored output (run the block first): its columns, types and which columns have no missing values. Add ranges, allowed values and unique keys, then set the contract in the block's settings.

```text
mage contract-draft [OPTIONS] PROJECT_PATH PIPELINE_UUID BLOCK_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `BLOCK_UUID` | uuid of the block whose output to describe. (required) |
| `--name` | contract name; the block uuid by default. |
| `--write, --no-write` | save it as `contracts/<name>.yaml`. |
| `--force, --no-force` | replace an existing contract file. |

**Draft a contract from a block's stored output**

```bash
$ mage contract-draft demo example_pipeline load_titanic
name: load_titanic
version: 1.0.0
columns:
  PassengerId:
    type: integer
    nullable: false
  Survived:
    type: integer
    nullable: false
  Pclass:
    type: integer
    nullable: false
  Name:
    type: string
    nullable: false
  Sex:
    type: string
    nullable: false
  Age:
    type: float
  SibSp:
    type: integer
    nullable: false
  Parch:
    type: integer
    nullable: false
  Ticket:
    type: string
    nullable: false
  Fare:
    type: float
    nullable: false
  Cabin:
    type: string
  Embarked:
    type: string
```

## mage data sample

Copies a masked sample of production tables to `.mage/dev_data/<name>/`.

```text
mage data sample [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` | the sample, `data_samples/<name>.yaml`. (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage examples amplitude-kafka

Write events to a Kafka topic as Amplitude's Confluent Kafka REST destination does: each event as JSON, keyed by user_id.

```text
mage examples amplitude-kafka [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--topic` | the topic to write. (default `amplitude-events`) |
| `--bootstrap` | Kafka servers; KAFKA_BOOTSTRAP. |
| `--count` | events to write. (default `100`) |
| `--rate` | events per second. (default `10`) |
| `--compression` | zstd, lz4 or gzip, for the producer batches. |

## mage examples amplitude-server

Run a local Amplitude with a demo music app's events, for the Amplitude tutorials: the Export, Dashboard REST, Taxonomy, Annotations and Cohorts APIs, and the Batch Event Upload API that takes events and user properties, without an account.

```text
mage examples amplitude-server [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--port` | the port to answer on. (default `18765`) |
| `--days` | days of events it holds, up to now. (default `7`) |
| `--host` | the address to answer on. (default `127.0.0.1`) |

## mage examples amplitude-webhook

Send events to a stream as Amplitude's Webhook destination does: one event per request, in Amplitude's event format, some sent again.

```text
mage examples amplitude-webhook [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--pipeline` | a stream running on the local engine (its Run tab). |
| `--project` | the project of that stream. (default `.`) |
| `--url` | a service's messages URL: `https://<service>/v1/streams/<pipeline>/messages`. |
| `--token` | the service's ingest token; MAGE_SERVICE_INGEST_TOKEN. |
| `--count` | events to send. (default `100`) |
| `--rate` | events per second. (default `10`) |
| `--retry-share` | share of events sent twice, as Amplitude retries them. (default `0.05`) |

## mage examples generate

Send synthetic messages to a stream example's source.

```text
mage examples generate [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` | the example; mage examples streams lists them. (required) |
| `--rate` | messages per second. (default `50`) |
| `--seconds` | how long to send. (default `60`) |
| `--count` | send this many, at the rate. |
| `--seed` | repeat the same messages. |
| `--bootstrap` | Kafka servers; KAFKA_BOOTSTRAP. |
| `--nats-url` | the NATS server; NATS_URL. |
| `--target` | another topic or subject; a folder for the files example. |
| `--project` | the project, for a webhook example. (default `.`) |
| `--pipeline` | the running pipeline, for a webhook example; `<name>_stream`. |

## mage examples retail

Write a shop's customers and a year of orders into `<project>/data/shop` as Parquet, for the retail tutorials in Python, R, Rust and SQL.

```text
mage examples retail [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |

**Write the retail example dataset into the project**

```bash
$ mage examples retail demo
Wrote 2,000 customers and 30,300 order rows (300 of them duplicated) to
/home/me/projects/demo/data/shop.
```

## mage examples stream

Write a stream example into a project: its pipeline, files and a sample.

```text
mage examples stream [OPTIONS] NAME [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `NAME` | the example; mage examples streams lists them. (required) |
| `PROJECT_PATH` | path of the MageML project. |
| `--pipeline` | the pipeline name; `<name>_stream`. |

## mage examples streams

The stream examples there are, and what each teaches.

```text
mage examples streams [OPTIONS]
```

**The stream examples there are**

```bash
$ mage examples streams
orders  Order events to clean facts: Parse and validate orders; a broken order goes to dead letters with its
error and the others flow on; replay after the fix.
iot  IoT telemetry with branches: A NATS JetStream source, two branches after one block, and a sink on each.
payments  Real-time payment risk scoring: A model loaded once per worker and kept, scoring each batch in one
call.
clickstream  Clickstream to PostgreSQL: Upserts by an event id: a replayed batch writes nothing twice, so the
sink is idempotent and replicas can scale out.
cdc  Database change capture to Kafka: Changes of a PostgreSQL table by logical replication, transactions kept
whole, the slot holding the position.
files  Landed files to PostgreSQL: New CSV files in a folder or bucket, each read once; rows and positions
commit together, so a crash writes no row twice.
webhooks  Webhooks to a queue: Senders answered once the queue took their events; an Idempotency-Key makes a
retry safe; a send-only token.
multilang  Multi-language stream: A Python block and a Rust block: two runs of one language each, one boundary
where messages cross as JSON (see the Compile panel).
```

## mage monitor-silence

Silence a monitor's notifications for a while, a known failure being worked on. Its checks still run and fail_block still fails the block.

```text
mage monitor-silence [OPTIONS] PROJECT_PATH MONITOR
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `MONITOR` | name of the monitor (`monitors/<name>.yaml`). (required) |
| `--hours` | how long its notifications stop, at most 720 hours. |
| `--reason` | why, shown with the silence. |
| `--clear` | end the silence now. |

## mage monitor-status

Show a monitor's checks for the latest pipeline runs it watched.

```text
mage monitor-status [OPTIONS] PROJECT_PATH MONITOR
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `MONITOR` | name of the monitor (`monitors/<name>.yaml`). (required) |
| `--runs` | how many of the latest runs to show. (default `10`) |
