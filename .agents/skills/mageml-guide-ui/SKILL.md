---
name: mageml-guide-ui
description: Guides a person through MageML's web UI with each page and panel, and the UI path for each feature. Use when someone works in the browser, asks where a feature is in the UI, or a task is easier to show than to script.
---

# Guide a person through the UI

The UI at `http://localhost:6789` (or the server's address) writes the same files and
database rows as the CLI. Give the path as the person sees it, page then panel, and say
what they should see when it worked. Every feature also has a CLI or file path, in the
skill named in each row.

## Use another skill when

| The task | Skill |
| --- | --- |
| Do it from the terminal | `mageml-cli` |
| A page doesn't load, or fails behind a proxy | `mageml-troubleshoot`, `mageml-run-server` |
| Who may see which page | `mageml-secure-project` |
| Look at data in ColumnAtlas | `mageml-analyze-data` |
| The feature behind a page, built from files | The skill in that page's row below, such as `mageml-build-pipeline` or `mageml-triggers` |

## The left navigation

| Entry | What it is for | Skill |
| --- | --- | --- |
| Overview | Runs across the project: recent failures, counts, what runs now | `mageml-debug-run` |
| Pipelines | The list; **+ New** for Standard (batch), Data integration, Streaming, From a template, Import pipeline zip | `mageml-build-pipeline` |
| Triggers | Every trigger of the project | `mageml-triggers` |
| Pipeline runs | Every run, filterable by status and pipeline | `mageml-debug-run` |
| Incidents | Pipelines with a failed run in the last days, still failing first, with the run that recovered | `mageml-triage-project` |
| Dependencies | Which pipelines start or read which | `mageml-pipeline-topologies` |
| Datasets | Each dataset's freshness, checks, partitions and output | `mageml-backfills-and-partitions` |
| Monitors | Watches on block outputs across runs | `mageml-data-quality` |
| Ingestion | Copy a database into PostgreSQL and keep it in step | `mageml-data-integration` |
| Global data products | Outputs other pipelines read, kept fresh | `mageml-reuse-blocks` |
| Feature stores | Feast features, training sets, skew | `mageml-feature-store` |
| Services | Exported services: builds, deployments, runs | `mageml-export-service` |
| Workers | Python workers and the R and Rust environments | `mageml-python-workers` |
| Promotions | Pipelines proposed from another environment, with their diff | `mageml-promote-pipeline` |
| Apps and reports | Data apps and scheduled reports | `mageml-reports` |
| Shares | Tables shared with Delta Sharing | `mageml-share-data` |
| Templates | Block and pipeline templates | `mageml-reuse-blocks` |
| Files | The project's files; data files open in ColumnAtlas | `mageml-analyze-data` |
| Version control | Git: status, commit, push, branches | `mageml-version-control` |
| Secrets | Project secrets by name | `mageml-connect-data` |
| Terminal | A shell in the project folder, as the server's user | |
| Settings | Users, roles, permissions, preferences, Git sync, server health, audit log | `mageml-run-server` |

## A pipeline's pages

| Page | What it is for |
| --- | --- |
| Edit pipeline | The editor: blocks, their code, outputs and tests; **Compile** shows builds and errors |
| Triggers | The pipeline's triggers; **Run@once** starts a run now |
| Runs | Its runs; a run's page has block runs, logs, the run record and **Retry** |
| Backfills, Partitions | Rerun history; one period per run |
| Change previews | What the current code does to the data, against the last run (`mageml-test-pipeline`) |
| Monitor | Run and block durations over time |
| Logs | Every block's logs, filterable |
| Syncs | Streams and records of a data integration pipeline |
| Documentation | The pipeline's README and block docs (`mageml-document-pipeline`) |
| Pipeline settings | Retries, timeouts, concurrency, executor, variables types (`mageml-configure-pipeline`) |

## The editor's side panel

| Tab | Shows |
| --- | --- |
| Tree | The blocks and their dependencies; drag to connect |
| Block settings | The selected block's settings: retries, timeout, approval, worker, profile |
| Variables | Global variables, and the run variables blocks read |
| Secrets | Secrets the pipeline may use |
| Charts | Charts on block outputs |
| Add-on blocks | Callbacks and conditionals (`mageml-control-flow`) |
| Data | The selected block's output, with ColumnAtlas summaries over the whole output |
| Terminal | The shell, beside the code |
| Samples, Run, Dead letters | Streaming pipelines: messages in, a live run, rejected messages (`mageml-stream-pipeline`) |

## How to guide

- **One step per line**, naming the button as it reads: "Open **Triggers**, then **+ New
  trigger**, choose **Schedule**, set **Frequency** to **Daily**, then **Save**."
- **Say what success looks like**: "The trigger shows **Active** and a next run time."
- **Prefer files for what should be reviewed**: a trigger made in the UI lives in the
  database; saved to `triggers.yaml` it goes through Git (`mageml-triggers`).
- **Read before editing**: the editor and an agent editing files at once overwrite each
  other; ask the person to save and close the block first.

## Done when

| Claim | Evidence |
| --- | --- |
| Each step can be followed | It names the page, the panel and the button as they read on screen |
| Success is visible | You said what the person should see, and they confirmed they see it |
| What needs review is in a file | A trigger, variable or setting made in the UI was saved to its file and committed |
| Nobody overwrote anybody | The person saved and closed the block before files were edited outside the editor |

## Gotchas

- **The Terminal runs as the server's user**, with the server's credentials;
  `DISABLE_TERMINAL=1` turns it off.
- **Edits in a synced server's editor are lost** at the next Git sync
  (`mageml-version-control`).
- **A page that won't load behind a proxy** usually needs `MAGE_BASE_PATH` or
  `MAGE_ALLOWED_ORIGINS` (`mageml-run-server`).
