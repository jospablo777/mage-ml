# MageML features and their skills

Each feature, the skill that teaches it (with its config file, `mage` command and UI path),
and its documentation page. A skill named here that is not in your skills folder yet comes
with a later MageML; until then the documentation page is the guide.

## Build

| Feature | Skill | Docs |
| --- | --- | --- |
| Pipelines as files, block wiring, validation | `mageml-build-pipeline` | [core-abstractions](https://github.com/jospablo777/mage-ml/blob/main/docs-md/design/core-abstractions.md) |
| Python, SQL, R and Rust blocks | `mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` | [sql-blocks](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/sql-blocks.md) |
| Block templates, your own templates | `mageml-reuse-blocks` | [user-defined-templates](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/user-defined-templates.md) |
| One block in several pipelines; replicate, detach, reorder blocks | `mageml-reuse-blocks` | [reuse-blocks](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/reuse-blocks.md) |
| Dynamic blocks, conditionals, sensors, callbacks | `mageml-control-flow` | [dynamic-blocks](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/dynamic-blocks.md) |
| Markdown blocks, rich messages, pipeline READMEs | `mageml-document-pipeline` | [documentation](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/documentation.md) |
| Polars in blocks | `mageml-polars` | [polars](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/polars.md) |
| Mixing languages in one pipeline | `mageml-polyglot-pipeline` | [polyglot-pipeline](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/polyglot-pipeline.md) |
| Typed run variables | `mageml-variables` | [typed-run-variables](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/typed-run-variables.md) |
| Retries, timeouts, concurrency, block resources | `mageml-configure-pipeline` | [resources](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/resources.md) |
| Installing MageML, a new project | `mageml-setup-project` | [setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/setup.md) |
| A project's folders and files | `mageml-project-layout` | [project-files](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/project-files.md) |
| Designing a pipeline, data engineering patterns | `mageml-design-pipeline`, `mageml-data-engineering-patterns` | [pipeline-to-production](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/pipeline-to-production.md) |
| Pipeline shapes and their costs | `mageml-pipeline-topologies` | [pipeline-shapes](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/pipeline-shapes.md) |
| Table models: grain, facts, dimensions, history | `mageml-data-modeling` | [data-loading](https://github.com/jospablo777/mage-ml/blob/main/docs-md/design/data-loading.md) |
| dbt projects in pipelines: model and command blocks, sources, snapshots | `mageml-dbt` | [overview](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/dbt/overview.md) |
| Transformations: dedup, joins, windows, incremental | `mageml-transform-data` | [retail-python](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/retail-python.md) |
| pandas 3 blocks | `mageml-pandas` | [python-workers](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/python-workers.md) |
| Converting scripts, notebooks and DAGs | `mageml-convert-code` | [importing-pipelines](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/importing-pipelines.md) |
| Sample data, the playground, stream examples | `mageml-examples` | [playground](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/playground.md) |

## Environments

| Feature | Skill | Docs |
| --- | --- | --- |
| Pipeline environments, dependencies | `mageml-python-environments` | [pipeline-environments](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/pipeline-environments.md) |
| Python workers (pandas 2, other Python versions) | `mageml-python-workers` | [python-workers](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/python-workers.md) |
| R environment and packages | `mageml-r-environment`, `mageml-r-packages` | [r-setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/r-setup.md) |
| Rust environment and builds | `mageml-rust-environment` | [rust-setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/rust-setup.md) |

## Data

| Feature | Skill | Docs |
| --- | --- | --- |
| Connections and profiles (io_config.yaml), secrets | `mageml-connect-data` | [io_config_setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/io_config_setup.md) |
| Writing results: tables, files, object storage, Delta, upserts, rerun-safe writes | `mageml-export-data` | [data-loading](https://github.com/jospablo777/mage-ml/blob/main/docs-md/design/data-loading.md) |
| Object storage: S3, GCS, Azure Blob, IBM COS, MinIO; partitioned folders | `mageml-object-storage` | [data-loading](https://github.com/jospablo777/mage-ml/blob/main/docs-md/design/data-loading.md) |
| PostgreSQL, DuckDB | `mageml-postgres`, `mageml-duckdb` | [DuckDB](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/DuckDB.md) |
| Syncs (integration pipelines), CDC | `mageml-data-integration` | [data-integration-pipeline](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/data-integration-pipeline.md) |
| Streams: sources, transformers, sinks, dead letters | `mageml-stream-pipeline` | [introduction](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/streaming/introduction.md) |
| IBM Cloud: COS, Event Streams, MQ, Db2, Cloud Databases, Secrets Manager, Code Engine | `mageml-ibm-cloud` | [ibm-cloud](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/ibm-cloud.md) |
| Amplitude: read, sync, stream, send | `mageml-amplitude` | [overview](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/amplitude/overview.md) |
| APIs: REST, GraphQL, gRPC; MLflow and Feast servers (every endpoint) | `mageml-apis` | [load-api-data](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/load-api-data.md) |
| Feast features | `mageml-feature-store` | [feast-features](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/feast-features.md) |
| Exact types and values across languages and retries | `mageml-data-types`, `mageml-data-correctness` | [postgres-data-integrity](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/postgres-data-integrity.md) |
| MySQL, Snowflake, ClickHouse | `mageml-mysql`, `mageml-snowflake`, `mageml-clickhouse` | [MySQL](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/MySQL.md) |
| Kafka and compatible brokers | `mageml-kafka` | [kafka-rust-destination](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/kafka-rust-destination.md) |
| Change data capture | `mageml-cdc` | [postgres-log-based](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/postgres-log-based.md) |
| Spatial data: GeoDataFrames, GeoParquet, CRS, spatial joins | `mageml-geospatial` | [playground](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/playground.md) |
| Data lakes: partitioned Parquet, Delta, Iceberg | `mageml-data-lake` | [delta-rust-destination](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/delta-rust-destination.md) |
| Schema changes, moving data between databases | `mageml-migrate-database` | [data-contracts](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/data-contracts.md) |
| Repairing bad or missing data | `mageml-repair-data` | [overview](https://github.com/jospablo777/mage-ml/blob/main/docs-md/orchestration/backfills/overview.md) |

## Quality

| Feature | Skill | Docs |
| --- | --- | --- |
| @test checks, golden runs, change previews | `mageml-test-pipeline` | [change-previews](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/change-previews.md) |
| Code standards: blocks, types, errors, logs, linters | `mageml-engineering-practices` | [logging](https://github.com/jospablo777/mage-ml/blob/main/docs-md/observability/logging.md) |
| Reviews and audits: a checklist with evidence commands, anti-patterns | `mageml-review-pipeline` | [cli](https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli/index.md) |
| Robustness: a guard per failure mode, approval steps, tests that force each failure | `mageml-robustness` | [approval-steps](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/approval-steps.md) |
| Data contracts and quarantine | `mageml-data-quality` | [data-contracts](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/data-contracts.md) |
| Output monitors (drift, row counts, freshness) | `mageml-data-quality` | [monitoring](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/monitoring.md) |
| Masked development data samples | `mageml-test-pipeline`, `mageml-sanitize-data` | [development-data](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/development-data.md) |
| Column tags, roles and masking | `mageml-sanitize-data` | [column-governance](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/column-governance.md) |

## Run

| Feature | Skill | Docs |
| --- | --- | --- |
| Triggers: schedules, API, after other pipelines | `mageml-triggers` | [triggering-pipelines](https://github.com/jospablo777/mage-ml/blob/main/docs-md/orchestration/triggers/triggering-pipelines.md) |
| Airflow DAGs that run MageML pipelines (mageml-airflow operators, assets) | `mageml-airflow` | [mageml-airflow](https://github.com/jospablo777/mage-ml/blob/main/packages/mageml-airflow/README.md) |
| Backfills and partitions | `mageml-backfills-and-partitions` | [partitions](https://github.com/jospablo777/mage-ml/blob/main/docs-md/orchestration/partitions.md) |
| Approval steps | `mageml-human-review` | [approval-steps](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/approval-steps.md) |
| Run records, reproduce, run-diff | `mageml-debug-run` | [run-records](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/run-records.md) |
| Run timeline, compilation, block fusion | `mageml-optimize-pipeline` | [compilation](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/compilation.md) |
| Spark over Spark Connect: batch blocks, streams on Structured Streaming | `mageml-spark` | [spark-streams](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/spark-streams.md) |
| Heavy blocks on Kubernetes or Ray | `mageml-heavy-compute` | [heavy-block-on-kubernetes](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/heavy-block-on-kubernetes.md) |

## Look

| Feature | Skill | Docs |
| --- | --- | --- |
| ColumnAtlas, stored outputs, data files | `mageml-analyze-data` | [column-atlas](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/column-atlas.md) |
| Watch from the terminal (mage tui), health | `mageml-triage-project` | [watch-from-the-terminal](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/watch-from-the-terminal.md) |
| Datasets and column lineage | `mageml-datasets` | [datasets](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/datasets.md) |

## Share

| Feature | Skill | Docs |
| --- | --- | --- |
| Reports, data apps | `mageml-reports`, `mageml-data-apps` | [reports](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/reports.md) |
| Delta Sharing | `mageml-share-data` | [delta-sharing](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/delta-sharing.md) |

## ML

| Feature | Skill | Docs |
| --- | --- | --- |
| Training, experiments, release rules | `mageml-train-model`, `mageml-evaluate-model`, `mageml-track-experiments` | [experiments](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/experiments.md) |
| Model releases, rollouts, retraining on drift | `mageml-release-model`, `mageml-roll-out-model`, `mageml-retrain-on-drift` | [model-releases](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-releases.md) |
| Model inference in pipelines and services | `mageml-model-inference` | [model-inference](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-inference.md) |
| Designing an ML system | `mageml-design-ml-system` | [model-inference](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-inference.md) |
| Model monitoring: drift, performance | `mageml-monitor-model` | [ml-monitoring](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/ml-monitoring.md) |

## Ship

| Feature | Skill | Docs |
| --- | --- | --- |
| Exported services (HTTP, schedules, streams) | `mageml-export-service`, `mageml-operate-service` | [export-a-service](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/export-a-service.md) |
| Promotions between environments, project export and import | `mageml-promote-pipeline` | [promotions](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/promotions.md) |
| Git sync and version control | `mageml-version-control` | [version-control](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/data-sync/version-control.md) |
| CI/CD | `mageml-ci-cd` | [overview](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/ci-cd/overview.md) |

## Operate

| Feature | Skill | Docs |
| --- | --- | --- |
| How MageML works inside: server, scheduler, run engine, workers; editor vs mage run vs triggered runs | `mageml-architecture` | [architecture](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/deploying-to-cloud/architecture.md) |
| The server: settings, metadata database, health | `mageml-run-server` | [server-health](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/server-health.md) |
| Sign-in, roles, audit log | `mageml-secure-project` | [overview](https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/authentication/overview.md) |
| Alerts and external monitoring | `mageml-monitor-and-alert` | [alerting-slack](https://github.com/jospablo777/mage-ml/blob/main/docs-md/observability/alerting/alerting-slack.md) |
| Disk use and cleaning | `mageml-free-disk-space` | [free-disk-space](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/developer-ux/free-disk-space.md) |
| Fixing MageML itself, mage doctor | `mageml-troubleshoot` | [troubleshooting](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/troubleshooting.md) |
| Upgrades between MageML versions and library majors | `mageml-migrate` | [updating-mage](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/updating-mage.md) |
| Backups, upkeep, cleanup | `mageml-backup-and-restore`, `mageml-maintain-project` | [updating-mage](https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/updating-mage.md) |
| A fresh machine: install order, checks, Windows (WSL 2), proxies and offline | `mageml-setup-machine` | [setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/setup.md) |
| MageML on macOS and Linux | `mageml-run-on-macos`, `mageml-run-on-linux` | [setup](https://github.com/jospablo777/mage-ml/blob/main/docs-md/getting-started/setup.md) |
| Running streams: lag, repeats, dead letters | `mageml-operate-stream` | [introduction](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/streaming/introduction.md) |

## UI

| Feature | Skill | Docs |
| --- | --- | --- |
| Editor, file browser, terminal, dependency tree | `mageml-guide-ui` | [file-browser](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/developer-ux/file-browser.md) |

## Agents

| Feature | Skill | Docs |
| --- | --- | --- |
| Skills for coding agents (mage agents) | `mageml-cli` | [agent-skills](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/developer-ux/agent-skills.md) |
