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
for the skill that matches it and follow it. Read a skill's `references/` only when its
SKILL.md says to. The same skills ship with MageML: `mage agents install <project>` puts them
in a user's project.

<!-- skills:start (written by scripts/agents/write_agents_md.py) -->
| Skill | What it does |
| --- | --- |
| `mageml-backfills-and-partitions` | Reruns MageML pipelines over history with backfills (a run per date in a range) and keeps periods complete with partitions (a run and output per day, hour or value, with late-data waits, stale detection and catch-up). |
| `mageml-build-pipeline` | Creates or changes a MageML batch pipeline through its files (pipelines/<name>/metadata.yaml and one file per block), wires which block feeds which, then validates and runs it. |
| `mageml-cli` | Uses the mage command to find the right subcommand and its options, read a project's state (pipelines, runs, logs, triggers, settings, health) as text or JSON, and script MageML with exit codes. |
| `mageml-connect-data` | Connects MageML blocks to databases, warehouses and object storage through io_config.yaml profiles, with credentials from MageML secrets, environment variables or a cloud secret manager, and TLS checked as the database's own client does. |
| `mageml-data-engineering-patterns` | Chooses the data engineering design pattern for a problem (ingestion, errors, idempotency, enrichment and aggregation, data flow, security, storage, quality, observability) and implements it with MageML's features. |
| `mageml-data-integration` | Builds MageML data integration pipelines that sync a source (databases, SaaS APIs, files, object storage) into a destination, as files (the YAML source and destination blocks and the stream catalog), with full-table, incremental or log-based (CDC) replication and upserts, then runs and schedules them. |
| `mageml-data-integrity` | Makes sure MageML pipelines move data exactly and completely (no rows lost or duplicated across retries and reruns, values kept exact through types, time zones and languages, totals reconciled between source and destination, keys referenced correctly) and proves it. |
| `mageml-data-quality` | Enforces and watches data quality in MageML with data contracts (column and table rules that fail, warn or drop bad rows to quarantine, versioned and checked for breaking changes) and output monitors (drift, missing values, row counts, freshness), plus dataset freshness. |
| `mageml-debug-run` | Finds why a MageML pipeline run failed, was slow or gave wrong data, from the run's blocks, logs, run record and what changed since a good run, then fixes it and reruns only what is needed. |
| `mageml-design-pipeline` | Designs a MageML data pipeline from its requirements before any file is written (batch, stream or sync, the blocks and their boundaries, languages, incremental and idempotent loads, partitions and backfills, failure handling, tests and monitoring) and picks the shape that runs fastest. |
| `mageml-duckdb` | Uses DuckDB from MageML everywhere it appears (the io_config profile, SQL blocks over tables and Parquet or CSV files, Python loads and exports with exact types, Polars and upserts, R and Rust blocks, compiled SQL chains, stream sinks, development data, MotherDuck) with its one-writer rule and DuckDB 1.5 and 2 compatibility. |
| `mageml-postgres` | Uses PostgreSQL from MageML everywhere it appears (the io_config profile with TLS and SSH, Python loads and exports with exact types, Polars and upserts, SQL blocks, Rust blocks, data integration syncs and log-based CDC, stream sources and sinks) and as MageML's own metadata database. |
| `mageml-project-layout` | Explains a MageML project's folders and every YAML, TOML and lock file in it (project and pipeline metadata.yaml, io_config.yaml, triggers.yaml, services, workers, R and Rust environments, contracts, monitors, apps, reports, datasets), what each controls, who writes it and which skill changes it. |
| `mageml-python-blocks` | Writes the code of MageML Python blocks of every type (data loader, transformer, data exporter, custom, sensor, conditional, callback, dynamic) with MageML's decorators, inputs, outputs and tests, in pandas or Polars. |
| `mageml-r-blocks` | Writes MageML R blocks (data loaders, transformers, data exporters, custom blocks and conditionals in .r files) with their annotation comments, upstream tibbles, variables, tests, database and S3 helpers and secrets, in tidyverse style following R for Data Science (2e) and R Packages (2e). |
| `mageml-r-environment` | Installs R and rv for MageML, creates and checks a project's R environment (mage r setup, init, status, sync), chooses R versions with rig and keeps several named R environments. |
| `mageml-rust-blocks` | Writes MageML Rust blocks (data loaders, transformers, data exporters, custom blocks and conditionals in .rs files) with Polars LazyFrames, typed inputs, outputs, variables and test_ functions, the mage crate's database and storage clients, and idiomatic, fast Rust. |
| `mageml-rust-environment` | Sets up Rust for MageML blocks (the C toolchain, rustup, the project's Cargo workspace in <project>/rust), adds crates, keeps named Rust environments, manages the shared build cache and caches builds in CI. |
| `mageml-rv` | Manages the R packages of a MageML project with rv (rproject.toml and rv.lock in <project>/r), adding CRAN, Git, Bioconductor and local packages, pinning versions with dated snapshots, upgrading, and syncing the library on another machine. |
| `mageml-setup-project` | Installs MageML with uv, creates a project, starts the server, chooses the metadata database and data folder, adds connector extras and upgrades MageML safely. |
| `mageml-sql-blocks` | Writes MageML SQL blocks (data loaders, transformers and exporters in .sql files) that run in PostgreSQL, MySQL, SQL Server, Snowflake, BigQuery, Redshift, ClickHouse, DuckDB, Trino, Db2 or Druid, with their configuration, write policy, upstream tables, variables and raw SQL. |
| `mageml-test-pipeline` | Tests MageML pipelines at every level (one @test per check in each block with informative messages, common test patterns, golden fingerprints of whole runs, change previews, fusion checks, pytest unit tests of pipelines with mocked I/O, masked development data samples) and runs them in CI. |
| `mageml-triggers` | Schedules and starts MageML pipelines with triggers (cron and interval schedules, API triggers with typed run variables, after-run triggers that chain pipelines), kept in triggers.yaml or made with mage triggers, with SLAs, landing times, run limits and per-environment filters. |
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
