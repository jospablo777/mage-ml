---
name: mageml-dbt
description: Runs dbt projects in MageML pipelines with model and command blocks, variables, tests and snapshots. Use when adding dbt to a pipeline, scheduling dbt models, or passing data between dbt and other blocks.
---

# dbt in MageML

MageML runs dbt Core in the pipeline's process: each dbt block is one `dbt` command, with
MageML's triggers, retries, logs and alerts around it. Install the adapters with
`uv pip install "mage-ml[dbt]"` (PostgreSQL, DuckDB, Snowflake, BigQuery, Redshift,
ClickHouse, Spark, Trino, SQL Server).

## Use another skill when

| The task | Skill |
| --- | --- |
| SQL blocks without dbt | `mageml-sql-blocks` |
| The profile and credentials of the database | `mageml-connect-data`, the database's skill |
| Facts, dimensions and type 2 history as a design | `mageml-data-modeling` |
| Schedule the dbt pipeline | `mageml-triggers` |
| Turn an existing dbt project's orchestration into MageML | `mageml-convert-code` |
| DuckDB's one-writer rule | `mageml-duckdb` |

## Layout

```text
<project>/
  dbt/shop/              # one folder per dbt project
    dbt_project.yml
    profiles.yml         # required here, at the dbt project's root
    models/  snapshots/  tests/
  dbts/build_marts.yaml  # the arguments of a command block
  pipelines/nightly/metadata.yaml
```

`profiles.yml` takes `{{ env_var('NAME') }}` and `{{ variables('name') }}`; keep passwords
in the environment or MageML secrets, never in the file.

## Two kinds of dbt block

| Block | Runs in a pipeline run | Use for |
| --- | --- | --- |
| Model (`language: sql`, `file_path` to a model or snapshot) | `dbt build --select <model>`: the model, then its tests (`dbt run` with `disable_tests: true`) | A model other blocks wait for or feed |
| Command (`language: yaml`, `dbt: {command: ...}`) | `dbt <command>` with the arguments in `dbts/<uuid>.yaml` | Many models at once: `build --select tag:nightly`, `snapshot`, `seed` |

```yaml
# pipelines/nightly/metadata.yaml
blocks:
- uuid: load_customers                     # Python: its output becomes a dbt source
  type: data_loader
  language: python
  upstream_blocks: []
  downstream_blocks: [dbt/shop/models/dim_customers]
- uuid: dbt/shop/models/dim_customers      # a model block
  type: dbt
  language: sql
  configuration:
    file_path: dbt/shop/models/dim_customers.sql
    dbt_profile_target: dev                # or '{{ variables("target") }}'
  upstream_blocks: [load_customers]
  downstream_blocks: [build_marts]
- uuid: build_marts                        # a command block
  type: dbt
  language: yaml
  configuration:
    dbt_project_name: dbt/shop
    dbt_profile_target: dev
    dbt: {command: build}
  upstream_blocks: [dbt/shop/models/dim_customers]
  downstream_blocks: []
name: nightly
type: python
uuid: nightly
```

```text
# dbts/build_marts.yaml: dbt's own arguments
--select fct_daily_revenue+ --exclude tag:slow
```

A model block runs only its model: a model it `ref`s must be built by its own block or a
command block that runs first. The editor adds those blocks for you; in files, wire them.

```bash
mage run <project> nightly --var day=2025-01-31
```

## Data between dbt and other blocks

- **Into dbt**: a Python, R or SQL block upstream of a model block is a source:
  `{{ source('mage_shop', 'nightly_load_customers') }}` (`mage_<dbt project>`,
  `<pipeline>_<block>`). MageML writes the block's output as the table
  `mage_nightly_load_customers` in the target's schema and declares it in
  `models/mage_sources.yml` before dbt runs.
- **Out of dbt**: a Python block downstream of a model block receives the model's rows,
  read with `dbt show` into pandas. For large models, read the table from the database in
  the Python block instead (`mageml-connect-data`).

## Variables

- Pipeline and run variables reach dbt as project variables:
  `WHERE day <= '{{ var("day") }}'` in a model, with `--var day=...` on the run.
- A command block's arguments are a template: `{{ variables("day") }}` works there, and
  `--vars '{...}'` adds to the forwarded ones.
- `dbt_profile_target` picks the profile target per run: `'{{ variables("target") }}'`
  with `prod` set on the production trigger (`mageml-triggers`).

## Tests and snapshots

- dbt tests (`data_tests:` in `schema.yml`, files in `tests/`) run in the model block's
  `dbt build`; a failing test fails the block and the run, and alerts like any failure.
- **Snapshots** keep type 2 history (`mageml-data-modeling`): a model block whose
  `file_path` is the snapshot file, or a command block with `dbt: {command: snapshot}`.
- `mage pipelines validate` checks the wiring; dbt checks the SQL when it compiles.

## Done when

| Claim | Evidence |
| --- | --- |
| The models build | `mage run <project> <pipeline>` exits 0, and the log shows `dbt build` passing for each model block |
| dbt's tests ran | The log lists each data test with `PASS`; none was skipped |
| Variables arrive | A run with `--var day=<day>` builds that day: the model's rows are that day's |
| Blocks around dbt connect | A Python block after a model block receives the model's rows (`mage outputs show`) |
| The target is deliberate | `dbt_profile_target` names the target, and production runs don't use the development one |

## Gotchas

- **`dbt deps` runs before every dbt block**: with `packages.yml`, each block reaches the
  package hub. Pin versions, and vendor packages for machines without internet.
- **DuckDB casts timestamps to dates in the session's time zone**, and a view is read in
  the reader's session. `CAST(timezone('UTC', ordered_at) AS DATE)` gives the UTC day
  everywhere; `settings: {TimeZone: UTC}` in the profile covers only dbt's own session.
- **DuckDB allows one writer**: a pipeline's other blocks must not hold the same file
  while dbt writes it (`mageml-duckdb`).
- **Model block names are paths**: the uuid is `dbt/<project>/models/<model>`; renaming a
  model file means renaming the block.
- **Threads and parallel blocks multiply connections**: dbt's `threads` times the blocks
  that run at once must fit the database's connection limit.
