# Integration tests

Tests that run Mage against real services. The unit tests under `mage_ai/tests` mock the
drivers; these tests check what reaches the database and what comes back.

## Running

Requirements: Docker with Compose v2, R 4.6 and rv 0.20 on `PATH`, and the project
environment with the `postgres`, `mlflow`, `duckdb`, `s3`, `mysql`, `mongodb`, `clickhouse`,
`trino`, `pointblank` and `integrations-all` extras (`uv sync --group dev --extra postgres
--extra mlflow --extra duckdb --extra s3 --extra mysql --extra mongodb --extra clickhouse
--extra trino --extra pointblank --extra integrations-all`).
`make` installs the R packages of `r_env/` with `rv sync`.

```bash
make -C integration_tests test             # start the services, run every test
make -C integration_tests test-postgres    # PostgreSQL only
make -C integration_tests test-redis       # Redis only
make -C integration_tests test-api         # REST API only
make -C integration_tests test-feast       # Feast only
make -C integration_tests test-mlflow      # MLflow only
make -C integration_tests test-duckdb      # DuckDB only, no service needed
make -C integration_tests test-s3          # S3 (MinIO) only
make -C integration_tests test-mysql       # MySQL only
make -C integration_tests test-mongodb     # MongoDB only
make -C integration_tests test-clickhouse  # ClickHouse only
make -C integration_tests test-kafka       # Kafka only
make -C integration_tests test-trino       # Trino only
make -C integration_tests test-rabbitmq    # RabbitMQ only
make -C integration_tests test-nats        # NATS JetStream only
make -C integration_tests test-sqs         # Amazon SQS (ElasticMQ) only
make -C integration_tests test-pubsub      # Google Cloud Pub/Sub (its emulator) only
make -C integration_tests test-activemq    # ActiveMQ only
make -C integration_tests test-opensearch  # OpenSearch only
make -C integration_tests test-influxdb    # InfluxDB only
make -C integration_tests test-deploy      # mage service deploy to this Docker
make -C integration_tests test-streaming   # streaming pipelines
make -C integration_tests test-r           # R blocks, with R 4.6 and rv
make -C integration_tests test-soak        # the scheduler with many pipelines, 150 s
make -C integration_tests test-soak MAGE_TEST_SOAK_SECONDS=1800  # a longer soak
make -C integration_tests test-soak-fusion # the same with block fusion
make -C integration_tests test-kafka-outage # a Kafka broker down for 330 s under a stream
make -C integration_tests test-benchmark   # block fusion against block by block, no services
make -C integration_tests test PYTEST_ARGS='-n 4 -k conflicts'
make -C integration_tests down             # stop the services and drop their data
```

The services stay up between runs. PostgreSQL, MySQL, MongoDB, ClickHouse and MinIO keep their data in memory, so `down`
leaves nothing behind. Kafka's heap is 512 MB, Trino's 768 MB within a 2 GB limit,
ActiveMQ's 256 MB; ClickHouse uses at most 2 GB, RabbitMQ 512 MB, NATS 256 MB, ElasticMQ 128 MB, the Pub/Sub emulator 384 MB, OpenSearch 768 MB (heap 256 MB), InfluxDB 512 MB and
PostgreSQL's WAL 128 MB; MLflow runs without its job runner and MySQL without its
performance schema. The suite needs a Docker VM with 16 GB of memory. Ports default to 15432, 16379, 18000, 18100, 16566, 15000, 19000, 13306, 17017, 18123,
19092, 18080, 15673, 14222, 19324, 18681, 16613, 19200 and 18086;
set
`MAGE_TEST_POSTGRES_PORT`, `MAGE_TEST_REDIS_PORT`, `MAGE_TEST_API_PORT`,
`MAGE_TEST_FEAST_PORT`, `MAGE_TEST_MLFLOW_PORT`, `MAGE_TEST_S3_PORT`,
`MAGE_TEST_MYSQL_PORT`, `MAGE_TEST_MONGODB_PORT`, `MAGE_TEST_CLICKHOUSE_PORT`,
`MAGE_TEST_KAFKA_PORT`, `MAGE_TEST_TRINO_PORT`, `MAGE_TEST_RABBITMQ_PORT`,
`MAGE_TEST_NATS_PORT`, `MAGE_TEST_SQS_PORT`, `MAGE_TEST_PUBSUB_PORT`, `MAGE_TEST_ACTIVEMQ_PORT`, `MAGE_TEST_OPENSEARCH_PORT` or `MAGE_TEST_INFLUXDB_PORT` to change them. `make up` rebuilds the
service images when their files change. To use another interpreter, pass `PYTHON`, for
example `PYTHON=.venv/bin/python`.

PostgreSQL serves TLS with a certificate for `db.test` from a test CA, which `make up`
writes to `integration_tests/.certs` (`tls_certs.py`, git-ignored). Clients that use
`prefer`, the default, connect with TLS.

Without the `MAGE_TEST_*` variables the tests skip, so `pytest integration_tests` in a
plain checkout passes without Docker. `make ci` runs the same suite and fails when any
test skips. CI runs `make ci` in the `integration` job of `build_and_test.yml`.

## Layout

| Path | Contents |
| --- | --- |
| `compose.yaml` | PostgreSQL 16, MySQL 8.4, MongoDB 7.0 (8 does not start on Linux 6.19+), ClickHouse 25.8, Kafka 4.1, RabbitMQ 4.3, NATS 2.15, ElasticMQ 1.6 (SQS), Google's Pub/Sub emulator, ActiveMQ Classic 6.2, OpenSearch 2.19, InfluxDB 2.7, Toxiproxy 2.12, Trino 483, Redis 7, the test API, Feast, MLflow and MinIO, with health checks |
| `conftest.py` | Connection settings and fixtures. Every test gets its own PostgreSQL schema, dropped afterwards |
| `data/postgres_dataset.py` | Source table with 32 column types: hand-written edge rows plus seeded Faker rows in 8 locales. Also the SQL comparison used by every test |
| `postgres/` | Load, export, duplicate handling, column names, values, round trips and pipelines; and the PostgreSQL Singer source and destination (the engine's) run as programs: discovery, full and incremental syncs, upserts, LOG_BASED streams through a logical replication slot (`test_cdc.py`, `test_singer_log_based.py`), and parity with the recorded output of the Python programs they replaced |
| `redis/` | The scheduler's distributed lock |
| `services/api/` | A FastAPI service that serves and accepts data frames as JSON, NDJSON, CSV, Parquet and Arrow, exchanges images, and returns every kind of failure |
| `api/` | Pulling and pushing frames with pandas and Polars, failure handling, images, and Mage pipelines that call the API |
| `services/feast/` | Feast 0.66 as a microservice, with PostgreSQL as registry, offline store and online store. Feast requires pandas below 3, so it runs in its own container. Adds `/get-historical-features` and `/registry` to Feast's feature server |
| `feast/` | Online reads, pushes, writes, materialization and point-in-time retrieval, and Mage pipelines that pull features and write them back |
| `services/mlflow/` | MLflow 3.17 tracking server with PostgreSQL as backend store and proxied artifacts, seeded with an experiment, two runs, artifacts of several types, and a model registered as a cloudpickle version and a skops version with aliases |
| `mlflow/` | Experiments, runs, metric histories, registry and aliases, artifact listings and downloads over HTTP and with the client, models loaded both ways, and a Mage pipeline that logs predictions back |
| `data/duckdb_dataset.py` | DuckDB source table with one column per DuckDB type, limits and special values, and the SQL comparison for DuckDB |
| `duckdb/` | Loads in each mode, exports to new and existing tables, conflicts, names, database files and locking, reading Parquet, CSV and JSON, and Mage pipelines with Python and SQL blocks |
| `services/clickhouse/` | ClickHouse memory limits, so the suite fits in a Docker VM with 12 GB |
| `services/minio/` | MinIO RELEASE.2025-09-07T16-13-09Z built from source, since MinIO no longer publishes images |
| `data/s3_dataset.py` | Polars frame with one column per type Parquet stores, limits and special values, and a frame comparison |
| `s3/` | Mage's S3 client in each format with pandas, pyarrow-backed pandas and Polars, block output storage on S3, a pipeline whose block outputs live in S3, the S3 source of `mage_integrations`, and the engine's S3 and Delta Lake S3 Singer destinations |
| `data/mysql_dataset.py` | MySQL source table with one column per MySQL type, limits and special values, and a row comparison |
| `mysql/` | Loads in each mode, exports to new and existing tables, names, upserts, transactions, and a Mage pipeline with Polars; and the MySQL Singer source and destination (the engine's) run as programs: discovery, full and incremental syncs, upserts, and SSH tunnels through an OpenSSH bastion (`test_ssh_tunnel.py`) |
| `clickhouse/` | Mage's ClickHouse client: column types for every value, the table engine, names, write policies, appends, Polars frames and loads; a ClickHouse SQL block between Python blocks; and the engine's ClickHouse Singer destination |
| `services/trino/` | Trino 483, with a heap of 768 MB, and three catalogs: memory; iceberg, with tables in MinIO and a JDBC catalog in PostgreSQL; delta, with Delta Lake tables and a file metastore in MinIO. `setup/` creates the catalog's database and tables and the bucket before Trino starts |
| `trino/` | Mage's Trino client in each catalog: column types for every value, special values, write policies, appends by name, batched inserts, loads in each mode and errors; a Trino SQL block between Python blocks; and the Trino destination of `mage_integrations` |
| `kafka/` | Mage's Kafka sink and source with the default settings, batches with every value type, acknowledged and failed sends, committed offsets in single-message mode, and metadata; and the Kafka destination of `mage_integrations` |; `test_stream_conformance.py`: two sinks with one failing (no early commit), a slow sink with bounded memory, and SIGTERM draining so a restart repeats nothing
| `rabbitmq/` | Mage's RabbitMQ source and sink: acks, acks by the transformer, failed handlers, inactivity timeouts, the prefetch count, batches, confirms, value encoding, and credentials that a URL must quote, which are not printed |
| `nats/` | Mage's NATS JetStream source, pull and push, and sink: acks after the handler, redelivery, text messages, idle push consumers, connection errors, value encoding and missing streams |; `test_partition.py`: the stream's connection to NATS cut through toxiproxy while messages arrive, then every message written exactly once
| `sqs/` | An exported stream from an SQS queue: each message written once, a batch longer than the visibility timeout, deletes after the sink, restarts, and RAW_VALUE text |
| `pubsub/` | An exported stream from a Pub/Sub subscription to a topic: MageML's message shape with attributes, each message published once, a batch longer than the ack deadline, restarts |
| `activemq/` | Mage's ActiveMQ source and sink: acks after the handler, failed handlers, batches, and persistent JSON; and an exported stream between two queues: text bodies, each message sent once, persistent with its headers, restarts |
| `opensearch/` | An exported stream from a webhook to OpenSearch: messages as documents with exact values, `_id` so a replayed batch writes nothing twice (`index` and `create`), and a document the mapping refuses stopping the stream with the reason |
| `influxdb/` | MageML's InfluxDB stream sink: a batch written when batch_write returns, messages without a time kept apart, a rejected write raising; and an exported stream from a webhook: points with exact integers and escaped tags, a refused write stopping the stream |
| `deploy/` | `mage service deploy` to the Docker of this machine: the image built, the container answering with its token and the environment's variables, status reading the labels, a redeploy keeping the previous container, and rollback; it removes its containers, volume and image. `test_kubernetes_deploy.py` deploys to a kind cluster made for it (`MAGE_TEST_KIND_CLUSTER=<name>`): a run through the port-forward, a deploy missing a required variable undone with its Secret, and rollback |
| `streaming_runner.py` | Runs a streaming pipeline as a trigger runs it and as the notebook's Execute pipeline runs it, until the test stops it |
| `streaming/` | The PostgreSQL streaming source (`test_postgres_cdc.py`): typed changes, restarts, TOASTed values, table filters and notebook checks. Streaming pipelines from Kafka, RabbitMQ, NATS, ActiveMQ, MongoDB change streams and PostgreSQL changes to Kafka, RabbitMQ, NATS, ActiveMQ, PostgreSQL, MongoDB, MySQL and ClickHouse, run both ways; source and sink blocks run from the notebook; and the source and sink templates |
| `mongodb/` | Mage's MongoDB client: every value type, upserts, replace, exact loads, credentials; the MongoDB source and destination run as programs, from discovery to an incremental sync and a copy between databases; and the change stream source: errors, resuming after a restart, database watches, start times and JSON encoding |
| `benchmark/` | A 5-block pandas chain run block by block and fused, each job in its own process; fails when the fused run takes more than 75% of the time or the outputs differ. `MAGE_BENCHMARK_ROWS` sets the rows, `MAGE_BENCHMARK_RESULTS` writes the timings as JSON |
| `soak/` | Mage's scheduler in its own process, with a PostgreSQL metadata database and Redis locks, running chain, retry, failing and fan-out pipelines from once and every-minute triggers; every run must finish once with its result; with `make test-soak-fusion`, each chain must run in one process. It runs through `make test-soak`, `make test-soak-fusion` and `make test-soak-engine`: 150 s on each push, 30 minutes each night with the Kafka outage test (`.github/workflows/fault_soak.yml`) |
| `r_env/` | The rv environment of the R tests: R 4.6, the tidyverse, mageml's dependencies, DBI with RPostgres, RMariaDB, duckdb and RSQLite, httr2, pointblank, testthat, lintr and roxygen2, pinned in `rv.lock` |
| `data/r_dataset.py` | pandas frame with every type that crosses between Python and R, edge rows and seeded rows, and the comparisons of what comes back |
| `r/` | R blocks: every type round trip, tidyverse transformations, errors, tests, timeouts, the checks of the environment, `mage r` commands, the mageml package's testthat tests, lintr, `R CMD check` and generated docs, pipelines that chain Python, R, Polars and SQL blocks and write to PostgreSQL with SQL exporters and with DBI, and every R block template, linted and run against files, S3, the API, PostgreSQL, MySQL, DuckDB and SQLite |
| `mage_runner.py` | Runs the pipelines in `project/` through Mage's trigger, scheduler and executor |
| `project/` | Mage project with the pipelines the `postgres/`, `api/`, `feast/`, `mlflow/`, `duckdb/`, `s3/`, `mysql/`, `clickhouse/`, `trino/`, `streaming/` and `r/` tests run |

## How tables are compared

`postgres_dataset.mismatches` compares two tables row by row in SQL with
`IS DISTINCT FROM`, after casting the target column to the source type. A failure names
each column with differences and shows up to five rows, with both values. Comparing in
the database avoids a second conversion through Python, which could hide the same loss
the test looks for. `test_comparison_reports_a_change_in_every_column` checks that the
comparison detects a change in every column type.

## Adding a test

Use the `schema` fixture for tables, and `source_table` for the shared dataset. When a
test finds a bug, fix it in Mage and keep the test. Record the bug in
`docs/development/postgres-data-integrity.md`.
