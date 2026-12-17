---
name: mageml-architecture
description: Explains how MageML works inside, with its server, scheduler, run engine, workers and stores. Use when reasoning about where code runs, why a run behaves differently in the editor, or how to scale or place MageML.
---

# How MageML works inside

```text
  browser / mage CLI ──HTTP──> server (API, editor kernel, auth)
                                  │
                                  ├── scheduler ── creates runs from triggers, every ~10 s
                                  │       │
                                  │       └── run engine (mage-service jobs, Rust)
                                  │               └── warm Python job workers ── blocks
                                  │                        ├── Python workers (own packages)
                                  │                        ├── R (Rscript), Rust (built programs)
                                  │                        └── executors: k8s, Ray, ECS, ...
                                  │
           metadata database <────┤  triggers, runs, block runs, users, secrets, audit log
           data folder      <─────┘  block outputs (Parquet), logs, run records, caches
```

| Part | What it does | Where its state is |
| --- | --- | --- |
| Server | The API and UI, the editor's kernel, sign-in | Nothing of its own |
| Scheduler | Turns triggers into pipeline and block runs, retries, timeouts, alerts | The metadata database |
| Run engine | Runs block jobs in warm Python processes (`mage-ml[services]`; `MAGE_JOB_ENGINE=off` uses a new process per job) | None |
| Workers | Python blocks with other packages or Python versions (`mageml-python-workers`) | `~/.cache/mage/environments` |
| Metadata database | SQLite by default, PostgreSQL (or SQL Server) for a team | `MAGE_DATABASE_CONNECTION_URL` |
| Data folder | Outputs as Parquet, logs, run records | `MAGE_DATA_DIR/<project>`, or `remote_variables_dir` in object storage |
| The project | Code and settings, all files | Git (`mageml-project-layout`) |

## Use another skill when

| The task | Skill |
| --- | --- |
| Run the server for a team | `mageml-run-server` |
| Retries, timeouts, concurrency and resources | `mageml-configure-pipeline` |
| A run on Kubernetes, Ray or a cloud task | `mageml-heavy-compute` |
| Pipelines that run without the server | `mageml-export-service` |
| A part is broken | `mageml-troubleshoot` |
| Why a run is slow | `mageml-optimize-pipeline` |
| The objects and their names | `mageml-concepts` |

## One run, three ways

The same pipeline runs differently depending on what starts it. Most "works here, fails
there" questions come from this table.

| | Editor | `mage run` | Triggered run (schedule, API, backfill) |
| --- | --- | --- | --- |
| Process | The editor's kernel, kept between runs | The command's process | The run engine's workers |
| Fusion of block chains | No | Yes, when every block can fuse | Yes (`mageml-optimize-pipeline`) |
| Executors (k8s, Ray, ECS) | No: runs locally | No: runs locally | Yes (`mageml-heavy-compute`) |
| Approval steps | Run without asking | Run without asking | Wait for a person (`mageml-human-review`) |
| Release checks for models | No | No | Yes (`mageml-release-model`) |
| Reports `after:` and after-run triggers | No | No | Yes |
| Retries from `retry_config` | No | Yes (`--no-retry` for one attempt) | Yes (`mageml-configure-pipeline`) |
| Timeouts from settings | No | No | Yes |
| Records (run, outputs, run record) | Outputs only | Yes (`mage runs list`) | Yes |

Test what production does with a trigger run once (`mage triggers run`), not only with
`mage run`.

## Outside the server

- **Exported services** (`mageml-export-service`): a pipeline built into an image the Rust
  engine runs, with no server, scheduler or metadata database; its own schedules, HTTP API
  and run history.
- **Streams** run on the stream engine, one small service per pipeline; or on Spark
  (`mageml-spark`).
- **Airflow** can start runs through the API (`mageml-airflow`).

## Scaling and placement

- **Split web and scheduler**: `mage start <project> --instance-type web_server` and
  `--instance-type scheduler`, sharing the database and data folder.
- **One scheduler** unless `REDIS_URL` is set; a second one waits on a lease and takes over
  when the first stops. Each trigger occurrence runs once, claimed in the database.
- **Shared storage**: every process that runs blocks must see the same outputs: one
  machine, a shared volume, or `remote_variables_dir` in object storage.
- **The database**: SQLite for one machine; PostgreSQL for a team, several processes or
  machines (`mageml-run-server`, `mageml-migrate-database`).

## Done when

| Claim | Evidence |
| --- | --- |
| You can say where the code ran | For the run in question you name the process: the editor's kernel, the `mage run` command, or the engine's workers |
| The mode explains the symptom | The row of "One run, three ways" that differs between the two runs is named |
| Production was tested as production | One triggered run (`mage triggers run`) passed, not only `mage run` or the editor |
| A placement names its stores | Each process that runs blocks sees the same metadata database and the same outputs |

## Gotchas

- **The editor's kernel keeps state** between cell runs: imported modules and globals of
  other blocks. A pipeline that works in the editor may fail in a fresh process; check
  with `mage run`.
- **Blocks run in the project folder** in every mode, so relative paths are the
  project's; reports and apps run in their own folders (`MAGE_REPO_PATH`).
- **The scheduler ticks about every 10 seconds**: a trigger due now starts within a tick,
  not to the second.
