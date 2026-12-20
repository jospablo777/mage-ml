# AGENTS.md

MageML runs data and ML pipelines whose blocks are files in Python, SQL, R and Rust. This
repository is MageML itself: the Python package (`mage_ai/`), the Rust engine
(`mage_ai/pipeline_services/service/`), the `mage` command's Rust front end
(`rust/mageml_cli/`), ColumnAtlas (`rust/column_atlas/`), the frontend
(`mage_ai/frontend/`) and the docs (`docs/`).

## Skills for using MageML

Step-by-step guides for working with MageML are in `.agents/skills/`, one folder per skill in
the open Agent Skills format (agentskills.io). Before a task that uses MageML (building or
running a pipeline, a block, a connector, a service), open `.agents/skills/<skill>/SKILL.md`
for the skill that matches it and follow it. Every skill has the same three sections: **Use
another skill when** (leave at once if the task is there), **Done when** (the evidence the
work must show) and **Gotchas**. Read a skill's `references/` only when its SKILL.md says
to. Open at most three skills for a task: one for the work, one for the language or system,
one for checking it. The same skills ship with MageML: `mage agents
install <project>` puts them in a user's project.

<!-- skills:start (written by scripts/agents/write_agents_md.py) -->
### Understand MageML and set it up

| Skill | What it does |
| --- | --- |
| `mageml-concepts` | Explains MageML's objects and the words with several meanings, and maps every feature to its skill. |
| `mageml-architecture` | Explains how MageML works inside, with its server, scheduler, run engine, workers and stores. |
| `mageml-project-layout` | Explains a project's folders and every YAML, TOML and lock file in it. |
| `mageml-cli` | Finds the mage command for a task and reads project state as text or JSON. |
| `mageml-guide-ui` | Guides a person through MageML's web UI with each page and panel, and the UI path for each feature. |
| `mageml-examples` | Tries a MageML feature on sample data, with the retail dataset, stream examples and local mocks. |
| `mageml-setup-project` | Installs MageML with uv, creates a project and starts the server. |
| `mageml-setup-machine` | Prepares a fresh machine for MageML in order, with uv, MageML, R, Rust and Docker, each checked. |

### Design and build pipelines

| Skill | What it does |
| --- | --- |
| `mageml-design-pipeline` | Designs a pipeline from its requirements before any file is written. |
| `mageml-build-pipeline` | Creates or changes a batch pipeline from its files and runs it. |
| `mageml-pipeline-topologies` | Names the seven pipeline shapes and what each costs, from MageML's shape study. |
| `mageml-data-engineering-patterns` | Picks and implements data engineering design patterns in MageML. |
| `mageml-data-modeling` | Shapes tables for analysis with a grain, facts, dimensions, keys and history. |
| `mageml-control-flow` | Branches, waits, fans out and chains pipelines with conditionals, trigger rules, sensors and dynamic blocks. |
| `mageml-variables` | Parameterizes pipelines and runs with variables, typed and checked before any block runs. |
| `mageml-configure-pipeline` | Sets a pipeline's retries, timeouts, concurrency, memory, CPU and shared limits in metadata.yaml or the UI. |
| `mageml-reuse-blocks` | Reuses one step across pipelines with shared blocks, replicas, templates and global data products. |
| `mageml-convert-code` | Turns a script, notebook or DAG into a MageML pipeline and proves it gives the same output. |
| `mageml-document-pipeline` | Writes a pipeline's README from facts the project already holds, in Markdown or Quarto, with images. |
| `mageml-engineering-practices` | Applies software engineering to pipeline code with clear blocks, types, errors, logs, linters and tests. |

### Write blocks, by language and library

| Skill | What it does |
| --- | --- |
| `mageml-python-blocks` | Writes Python blocks of every type with decorators, inputs, outputs and @test checks. |
| `mageml-pandas` | Writes pandas blocks for pandas 3 in MageML, with pandas 2 in a worker when a library needs it. |
| `mageml-polars` | Writes Polars blocks with lazy frames, expressions and the streaming engine, in Python and Rust, on Polars 2. |
| `mageml-sql-blocks` | Writes SQL blocks for PostgreSQL, DuckDB, Snowflake, BigQuery and other databases. |
| `mageml-r-blocks` | Writes R blocks in tidyverse style with annotations, tests and database and S3 helpers. |
| `mageml-rust-blocks` | Writes fast, idiomatic Rust blocks with Polars, tests and MageML's database and storage clients. |
| `mageml-polyglot-pipeline` | Mixes Python, R, Rust and SQL blocks in one pipeline, with exact types and few costly switches. |
| `mageml-transform-data` | Writes transformations (dedup, joins, windows, reshapes, casts, incremental) in the right place and language. |
| `mageml-dbt` | Runs dbt projects in MageML pipelines with model and command blocks, variables, tests and snapshots. |
| `mageml-geospatial` | Works with spatial data with GeoDataFrames, GeoParquet, coordinate systems and spatial joins. |

### Environments and packages

| Skill | What it does |
| --- | --- |
| `mageml-python-environments` | Chooses where a Python package goes (MageML's, a pipeline's or a worker's environment) and installs it. |
| `mageml-python-workers` | Runs chosen Python blocks in workers with their own packages and Python, such as pandas 2. |
| `mageml-r-environment` | Installs R and rv and creates or repairs a project's R environment. |
| `mageml-r-packages` | Adds, pins and syncs the R packages R blocks use, with rv and rv.lock. |
| `mageml-rust-environment` | Sets up the Rust toolchain, the project's Cargo workspace, crates and the build cache for Rust blocks. |

### Connect, load and write data

| Skill | What it does |
| --- | --- |
| `mageml-connect-data` | Connects blocks to databases, warehouses and storage through io_config.yaml profiles. |
| `mageml-export-data` | Writes block results to tables, files, object storage, Delta tables, streams and syncs, safe to rerun. |
| `mageml-data-types` | Keeps values and their types exact between databases, pandas 2 and 3, Polars, R, Rust and files. |
| `mageml-object-storage` | Reads and writes files on S3, GCS, Azure Blob, IBM COS, MinIO and R2 from Python, R, Rust and DuckDB. |
| `mageml-data-lake` | Uses files as the storage layer, with partitioned Parquet, Delta and Iceberg tables read by DuckDB or Polars. |
| `mageml-apis` | Loads from and sends to HTTP APIs (REST, GraphQL, gRPC, MLflow, Feast) with retries, pagination and secrets. |
| `mageml-data-integration` | Syncs databases, APIs or files into a destination with integration pipelines and CDC. |
| `mageml-cdc` | Copies only what changed in a database by reading its change log, in syncs or streams. |

### Databases and other systems

| Skill | What it does |
| --- | --- |
| `mageml-postgres` | Uses PostgreSQL in every block language, in syncs and CDC, streams, and as the metadata database. |
| `mageml-duckdb` | Uses DuckDB in SQL, Python, R and Rust blocks, over its files and Parquet, CSV or S3. |
| `mageml-mysql` | Uses MySQL and MariaDB in every block language, with TLS, exact loads, upserts and binlog change capture. |
| `mageml-snowflake` | Uses Snowflake from SQL and Python blocks, with key-pair sign-in, upstream tables, exports and upserts. |
| `mageml-clickhouse` | Uses ClickHouse from SQL, Python, R and Rust blocks, as a sync source and destination and a change-capture mirror. |
| `mageml-kafka` | Connects MageML to Kafka (Confluent, Event Hubs, Event Streams, Redpanda) to read and write topics. |
| `mageml-spark` | Uses a Spark cluster from MageML over Spark Connect, for batch blocks and for streams on Structured Streaming. |
| `mageml-amplitude` | Reads Amplitude events, metrics and cohorts into MageML and sends events and user properties back. |
| `mageml-ibm-cloud` | Uses IBM Cloud Object Storage, Event Streams, MQ, Db2, Cloud Databases, Secrets Manager and Code Engine. |
| `mageml-airflow` | Runs MageML pipelines from Apache Airflow with the mageml-airflow operators, on a service or a server. |

### Streams

| Skill | What it does |
| --- | --- |
| `mageml-stream-pipeline` | Builds and runs streaming pipelines that process each message within seconds, from a source to sinks. |
| `mageml-operate-stream` | Keeps streams healthy when they lag, repeat, drop or stop, with positions, dead letters and savepoints. |

### Test pipelines and check data

| Skill | What it does |
| --- | --- |
| `mageml-test-pipeline` | Tests pipelines with one @test per check, golden runs, change previews and pytest. |
| `mageml-data-quality` | Enforces data rules with contracts and quarantine, and watches outputs with monitors. |
| `mageml-data-correctness` | Proves pipelines move data exactly and completely across retries, types and time zones. |
| `mageml-robustness` | Makes a pipeline survive failures with a guard for each failure mode, and tests each guard by forcing it. |
| `mageml-review-pipeline` | Reviews or audits a pipeline or pull request with a checklist, each check with its evidence command. |
| `mageml-analyze-data` | Looks at data before and after writing blocks, from the terminal and the UI, and analyzes it in blocks. |
| `mageml-sanitize-data` | Keeps personal data out of sight and out of development, with column tags, masking by role and masked samples. |

### Run, schedule, debug and speed up

| Skill | What it does |
| --- | --- |
| `mageml-triggers` | Schedules and starts pipelines with schedule, API and after-run triggers. |
| `mageml-backfills-and-partitions` | Reruns history with backfills and processes one period per run with partitions. |
| `mageml-human-review` | Makes a block wait for a person to approve it in triggered runs, with a timeout, notifications and a record. |
| `mageml-debug-run` | Finds why a run failed, hung, was slow or gave wrong data, then fixes and reruns it. |
| `mageml-troubleshoot` | Fixes MageML itself (server, editor, scheduler, database, builds, proxies), starting from mage doctor. |
| `mageml-triage-project` | Finds what is broken in a project right now and in what order to fix it, from the terminal. |
| `mageml-repair-data` | Repairs bad or missing data in a destination by rerunning blocks, periods, partitions and dead letters. |
| `mageml-optimize-pipeline` | Makes a slow or memory-heavy pipeline faster, measuring before and after. |
| `mageml-heavy-compute` | Runs a heavy block with more CPU, memory or a GPU, as a Kubernetes Job, a Ray job or a cloud task. |

### Machine learning

| Skill | What it does |
| --- | --- |
| `mageml-design-ml-system` | Plans an ML system before building it, with batch or online scoring, features, releases and retraining. |
| `mageml-train-model` | Trains models in pipelines with leak-free splits, MLflow runs linked to MageML runs, and registered versions. |
| `mageml-track-experiments` | Tracks and compares training runs with MLflow, linked by MageML to the pipeline runs that made them. |
| `mageml-evaluate-model` | Decides whether a model is good enough with metrics, intervals and release rules that gate its promotion. |
| `mageml-release-model` | Promotes and rolls back model versions, in the MLflow registry and in services that embed them. |
| `mageml-roll-out-model` | Rolls a challenger model out in a scoring service step by step, behind error and latency gates, with rollback. |
| `mageml-model-inference` | Scores data with trained models in Python, R or Rust blocks, in batch pipelines or behind HTTP. |
| `mageml-monitor-model` | Watches a released model's inputs, scores and performance with drift checks, metrics and NannyML. |
| `mageml-retrain-on-drift` | Starts a retraining pipeline when a monitor sees an output drift, with what failed passed as variables. |
| `mageml-feature-store` | Reads and writes Feast features from MageML blocks and checks that serving matches training. |

### Ship and operate

| Skill | What it does |
| --- | --- |
| `mageml-version-control` | Keeps a project in Git, with what to commit and ignore, branches, reviews and servers that sync from Git. |
| `mageml-ci-cd` | Checks a MageML project in CI without a server, with commands whose exit codes gate a pull request. |
| `mageml-promote-pipeline` | Moves pipelines from dev to staging to prod with promotions that are reviewed, approved and rolled back. |
| `mageml-export-service` | Exports pipelines as a service (HTTP API, schedules, streams, syncs) that runs without the MageML server. |
| `mageml-operate-service` | Deploys, watches, scales and rolls back exported pipeline services on Docker or Kubernetes. |
| `mageml-run-server` | Runs the MageML server for a team, with its database, data folder, sign-in, proxies, scheduler and upgrades. |
| `mageml-run-on-linux` | Runs MageML on Linux servers, with supported distributions, a systemd service, users and resource limits. |
| `mageml-run-on-macos` | Runs MageML on a Mac, with Apple silicon installs, R and Rust, sleep, file limits and macOS quirks. |
| `mageml-secure-project` | Secures a MageML project and server with sign-in, roles, secrets, exposure limits and an audit log. |
| `mageml-monitor-and-alert` | Alerts people when pipelines fail, run late or produce stale data, through Slack, email and other channels. |
| `mageml-backup-and-restore` | Backs up and restores what a project can't rebuild, with the metadata database, secrets key and data folder. |
| `mageml-maintain-project` | Keeps a MageML project healthy over months, with upgrades, cleanup, secret rotation and pruning. |
| `mageml-migrate` | Migrates pipelines across MageML versions, library majors and languages, proving outputs unchanged. |
| `mageml-migrate-database` | Changes table schemas without breaking pipelines, and moves data or MageML's metadata between databases. |
| `mageml-free-disk-space` | Finds what fills the disk on a MageML machine and frees it safely, then caps it. |

### Publish and share results

| Skill | What it does |
| --- | --- |
| `mageml-datasets` | Names the outputs people rely on as datasets, with owners, freshness limits, lineage and stale alerts. |
| `mageml-reports` | Renders notebooks, Python or Quarto files to HTML on a schedule or after runs, read by role and emailed. |
| `mageml-data-apps` | Serves Streamlit, Dash and Shiny apps from a project to signed-in users by role, reading its datasets. |
| `mageml-share-data` | Shares datasets with outsiders through Delta Sharing, with a token per recipient and tagged columns left out. |

### Changing MageML itself (not installed in projects)

| Skill | What it does |
| --- | --- |
| `mageml-dev-change-cli` | Adds or changes a mage command with its help, examples, Rust command list and generated docs. |
| `mageml-dev-fix-bug` | Fixes a bug in MageML itself with a test that fails without the fix, and the checks per area. |
| `mageml-dev-fix-ci` | Finds why MageML's CI failed and fixes the cause with a test, reproducing the failing job locally. |
| `mageml-dev-release` | Prepares and checks a MageML release (versions, notes, benchmarks, qualification) for a maintainer to publish. |
| `mageml-dev-write-skill` | Adds or changes a skill in MageML's .agents/skills, tested and shipped with the package. |
<!-- skills:end -->

## Changing MageML

Set up with `make dev_env` (uv, the versions in `uv.lock`), then run commands with
`uv run --no-sync`. Before a commit:

- Python: `.venv/bin/pre-commit run --files <changed files>` (ruff, isort), then the tests the
  change touches: `uv run --no-sync python -m pytest <tests> -q`.
- Rust (engine or CLI): `cargo fmt`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test` in the crate's folder.
- Docs: after editing `docs/`, run `uv run --no-sync python scripts/docs/export_markdown.py`
  and commit `docs-md/` with it. After changing a `mage` command, run
  `scripts/cli/write_commands_json.py` and `scripts/docs/cli_reference.py`.
- Frontend: rebuild both `yarn export_prod` and `yarn export_prod_base_path` in
  `mage_ai/frontend/` and commit both builds.
- Before pushing: `uv run --no-sync python scripts/dev/prepush.py`.

## Rules

- A change to how MageML behaves updates the skills that describe it, in the same commit
  (then `uv run --no-sync python scripts/agents/write_agents_md.py` for the table above);
  `mage_ai/tests/agent_skills/` checks their format and that every `mage` command in them
  exists.
- Every fix comes with a test that fails without it.
- No attribution lines for tools or assistants in commits or pull requests.
- Docs and skills are plain and technical; no em dashes.
