# Projects and runs

*Create a project, start the server, run pipelines and look into their runs.*

Create a project, start the server, run pipelines and look into their runs.

### Triggers, runs and their logs

```mermaid
flowchart TD
  create["mage triggers create<br/>mage triggers edit"] --> list["mage triggers list"]
  list --> onoff["mage triggers on"]
  onoff --> scheduler{{"the server's scheduler"}}
  now["mage triggers run"] --> waiting["a run waits to start"]
  scheduler --> waiting
  waiting --> running["running"]
  watch["mage runs wait<br/>mage logs -f"] -.-> running
  running --> completed["completed"]
  running --> failed["failed"]
  completed --> health["mage health"]
  failed --> logs["mage logs --level error"]
  logs --> retry["mage runs retry"]
  retry --> running
```

### The states of mage health

```mermaid
stateDiagram-v2
  direction LR
  [*] --> no_runs
  no_runs --> healthy: a run completes
  healthy --> failing: the newest run failed
  failing --> degraded: the next run completes
  degraded --> healthy: 7 days without a failure
  healthy --> degraded: a trigger 2 intervals late
  healthy --> degraded: an active trigger with settings the scheduler cannot read
  no_runs --> degraded: an active trigger with settings the scheduler cannot read
```

| Command | What it does |
| --- | --- |
| [`mage agents check`](#mage-agents-check) | Check that a project's skills and AGENTS.md section are those of the installed MageML: each skill current, outdated, edited, missing or retired, in every folder the install wrote, and copies in other skills folders it did not write. Exits with 1 when one is not current. |
| [`mage agents install`](#mage-agents-install) | Put this MageML's skills for coding agents in a project: one folder each in .agents/skills/ (and every other --skills-dir), in the open Agent Skills format, and a section of AGENTS.md (and every other --instructions-file) that says where they are and what each is for. Run it again after an upgrade: skills you edited stay unless --force. A folder or file left out of a later install loses what MageML wrote there. |
| [`mage agents list`](#mage-agents-list) | List the skills this MageML ships for coding agents, with what each is for. |
| [`mage agents pack`](#mage-agents-pack) | Zip each skill this MageML ships, one file per skill with its folder inside, for agent apps that take skills as uploads instead of reading a project's folder. |
| [`mage approvals`](#mage-approvals) | List the block runs that wait for an approval. |
| [`mage approve`](#mage-approve) | Approve a block run that waits for an approval, or reject it with --reject. |
| [`mage backfills cancel`](#mage-backfills-cancel) | Cancel a backfill: its runs not yet finished are cancelled; finished ones stay. |
| [`mage backfills create`](#mage-backfills-create) | Create a backfill: a run of the pipeline for each date from --start to --end, every --every. It says how many runs that is; --run starts them, otherwise mage backfills run does. Each run gets the date as execution_date (and ds, hr) in its variables. |
| [`mage backfills list`](#mage-backfills-list) | List the project's backfills: range, interval, status and their runs by status. |
| [`mage backfills run`](#mage-backfills-run) | Start a backfill: its runs are created, and the server's scheduler runs them. |
| [`mage golden compare`](#mage-golden-compare) | Compare a run with `golden/<pipeline>.yaml:` each block equal or different (rows, columns, values), and each effect count. Exits with 1 when anything differs. |
| [`mage golden record`](#mage-golden-record) | Write `golden/<pipeline>.yaml` from a completed run: a fingerprint of each block's outputs and the counts of the effect probes the file declares. |
| [`mage health`](#mage-health) | Show how a pipeline is doing: its runs over 30 days (a strip of statuses, success rates, p50 and p95 durations), the blocks that failed with their last error, and its triggers; a dashboard that refreshes itself. Exits with 3 when the pipeline is failing or degraded (--once, --json), for cron and CI. |
| [`mage init`](#mage-init) | Initialize MageML project. In a folder that exists, such as the current one (mage init .), it creates the files a project needs and leaves the folder's own as they are. |
| [`mage logs`](#mage-logs) | Print a run's logs, its blocks' and the scheduler's, in time order, every line in full; with filters by block, level and text, and -f to follow a run that is going on. |
| [`mage openapi`](#mage-openapi) | Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables. |
| [`mage outputs list`](#mage-outputs-list) | List each block's stored outputs for a run: type, rows and columns. Run with no outputs stored (an exporter that returns nothing) are left out. |
| [`mage outputs show`](#mage-outputs-show) | Show one stored output of a block: a table's columns and types, row count, statistics and first rows, or the value of an output that is not a table. |
| [`mage partitions`](#mage-partitions) | Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a partition is missing, queued, running, failed, stale (its code, or a declared upstream pipeline's same partition, changed after it ran) or done. |
| [`mage pipelines graph`](#mage-pipelines-graph) | Draw a pipeline's blocks in layers, each with the blocks it waits for, colored by type or, with --status, by how they ended in the last run. |
| [`mage pipelines list`](#mage-pipelines-list) | List a project's pipelines: type, blocks, triggers (active of all) and the last run. |
| [`mage pipelines show`](#mage-pipelines-show) | Show a pipeline: its blocks with what each waits for, the settings its runs use (retries, concurrency, executor, each block's own) with where each is set, its global variables, its triggers, its last runs and the editor's address for it. |
| [`mage pipelines validate`](#mage-pipelines-validate) | Check a pipeline, or every pipeline of the project, a line for each: every upstream block exists, no cycle, every block's type and language is one MageML runs, every block's file is there, Python files parse, and each Python or R block marks its function for its type (@data_loader, ...); each problem with its fix. Exits with 1 when there is one. |
| [`mage preview`](#mage-preview) | Preview what the pipeline's current code does to its data: the blocks that changed since a completed run, and those after them, run again on that run's stored inputs, and their outputs are compared with the run's (rows added, removed and changed by key). Exporters and sensors never run; SQL blocks on PostgreSQL or DuckDB write to a preview schema, never their own tables; so nothing reaches a destination. |
| [`mage reproduce`](#mage-reproduce) | Run a pipeline run again with the code it ran with (restored from its run record), its variables and its execution date, then compare every block's outputs with the original run's. The pipeline runs in full, so exporters write again. |
| [`mage reproduce-run`](#mage-reproduce-run) | The second half of `mage reproduce`, run in the restored copy of the project. |
| [`mage run`](#mage-run) | Run a pipeline here, without the server: each block as it starts and ends, then the seconds and tests of each. Exits with 1 when a block or a test fails. Ctrl+C stops the block that runs, with the programs it started, and exits with 130. |
| [`mage run-diff`](#mage-run-diff) | Compare what two runs of a pipeline ran with: code (with a diff of each changed file), Python, MageML and package versions, variables, and which blocks' outputs differ. |
| [`mage run-timeline`](#mage-run-timeline) | Show how long each block of a run waited, sat in the queue and ran. |
| [`mage runs cancel`](#mage-runs-cancel) | Cancel a run that has not finished, as the UI's Cancel does: its jobs stop. |
| [`mage runs list`](#mage-runs-list) | List a project's pipeline runs, newest first: pipeline, trigger, status, execution date, duration and the state of their blocks. |
| [`mage runs retry`](#mage-runs-retry) | Run a run's blocks again, as the UI's Retry does: those that did not complete, or a block and those after it with --from-block. The server's scheduler runs them. |
| [`mage runs show`](#mage-runs-show) | Show a run: its trigger, status, times, each block run with its duration, and the error each failed block of a mage run raised. |
| [`mage runs wait`](#mage-runs-wait) | Wait for a run to end, with its blocks' progress, and exit 0 when it completed, 1 when it failed or was cancelled: for scripts and CI after mage triggers run. |
| [`mage secrets delete`](#mage-secrets-delete) | Delete a secret. Blocks that read it fail until it is set again. |
| [`mage secrets list`](#mage-secrets-list) | List the project's secrets by name, with when each was set. Values are not shown. |
| [`mage secrets set`](#mage-secrets-set) | Set a secret: the value from standard input (echo "$TOKEN" \| mage secrets set ...), the hidden prompt, or --value. A secret of the same name is replaced. |
| [`mage start`](#mage-start) | Start the MageML server and UI. |
| [`mage triggers create`](#mage-triggers-create) | Create a trigger for a pipeline from options, or every trigger of a YAML file in the form of triggers.yaml. It is created inactive unless --status active: mage triggers on starts it. The API's checks apply (the cron, run variables, after-run loops). |
| [`mage triggers edit`](#mage-triggers-edit) | Change a trigger: its name, schedule, first run time, variables, description or landing time. Each change is printed before and after; mage triggers on and off change status. |
| [`mage triggers list`](#mage-triggers-list) | List a project's triggers: pipeline, name, type, schedule, status, next run (active time triggers) and the last run's status. |
| [`mage triggers off`](#mage-triggers-off) | Turn triggers off (inactive): no new runs start; runs in progress go on. |
| [`mage triggers on`](#mage-triggers-on) | Turn triggers on (active): the scheduler runs them from its next pass. |
| [`mage triggers run`](#mage-triggers-run) | Start a run of the trigger now, as the UI's Run now does. The server's scheduler runs it; `mage runs show` follows it. |
| [`mage triggers show`](#mage-triggers-show) | Show one trigger: its schedule, status, next run, last run and whether it is in code. |
| [`mage tui`](#mage-tui) | Every pipeline of the project at a glance, in the terminal: its state, last runs, 7-day success, p50 duration and triggers. Enter opens a pipeline's health, g its graph, r reads again, q quits. |
| [`mage variables list`](#mage-variables-list) | List a pipeline's global variables with their values and types. |
| [`mage variables set`](#mage-variables-set) | Set a global variable of a pipeline: a new one, or a new value. A variable with a declared type (variable_types) is checked against it. |
| [`mage variables unset`](#mage-variables-unset) | Remove a global variable of a pipeline. Blocks that read it get None. |
| [`mage verify-fusion`](#mage-verify-fusion) | Run a pipeline block by block, then with block fusion, and compare every block's stored outputs. Names the first block whose output differs. Both runs execute the whole pipeline, so exporters write twice. |

## mage agents check

Check that a project's skills and AGENTS.md section are those of the installed MageML: each skill current, outdated, edited, missing or retired, in every folder the install wrote, and copies in other skills folders it did not write. Exits with 1 when one is not current.

```text
mage agents check [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | the MageML project (the current folder by default). |
| `--root` | the folder that gets AGENTS.md and .agents/: the git repository's root around the project by default, else the project. |
| `--json` | print JSON (documented keys). |

## mage agents install

Put this MageML's skills for coding agents in a project: one folder each in .agents/skills/ (and every other --skills-dir), in the open Agent Skills format, and a section of AGENTS.md (and every other --instructions-file) that says where they are and what each is for. Run it again after an upgrade: skills you edited stay unless --force. A folder or file left out of a later install loses what MageML wrote there.

```text
mage agents install [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | the MageML project (the current folder by default). |
| `--root` | the folder that gets AGENTS.md and .agents/: the git repository's root around the project by default, else the project. |
| `--skills-dir` | where the skills go, from the root (.agents/skills by default); repeat it for agent tools that read another folder, such as .claude/skills or .bob/skills. |
| `--instructions-file` | the file that gets the section about the skills, from the root (AGENTS.md by default); repeat it for a tool that reads another file, such as CLAUDE.md. |
| `--force` | also replace skills you edited. |

## mage agents list

List the skills this MageML ships for coding agents, with what each is for.

```text
mage agents list [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--json` | print JSON (documented keys). |

## mage agents pack

Zip each skill this MageML ships, one file per skill with its folder inside, for agent apps that take skills as uploads instead of reading a project's folder.

```text
mage agents pack [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--out` | the folder that gets the zips. (default `mageml-skills`) |

## mage approvals

List the block runs that wait for an approval.

```text
mage approvals [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `--pipeline` | only this pipeline's runs. |

**Block runs waiting for an approval**

```bash
$ mage approvals demo
No block run waits for an approval.
```

## mage approve

Approve a block run that waits for an approval, or reject it with --reject.

```text
mage approve [OPTIONS] PROJECT_PATH BLOCK_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `BLOCK_RUN_ID` | the block run that waits (mage approvals). (required) |
| `--reject, --no-reject` | reject it instead: the block fails. |
| `--comment` | why, kept with the decision. |

## mage backfills cancel

Cancel a backfill: its runs not yet finished are cancelled; finished ones stay.

```text
mage backfills cancel [OPTIONS] PROJECT_PATH BACKFILL
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `BACKFILL` | the backfill, by id or by name. (required) |

**Cancel it (runs not finished are cancelled; finished ones stay)**

```bash
$ mage backfills cancel demo january
Cancelled backfill january.
```

## mage backfills create

Create a backfill: a run of the pipeline for each date from --start to --end, every --every. It says how many runs that is; --run starts them, otherwise mage backfills run does. Each run gets the date as execution_date (and ds, hr) in its variables.

```text
mage backfills create [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline to run for each date. (required) |
| `--name` | the backfill's name. (required) |
| `--start` | the first execution date, "2026-01-01" or "2026-01-01 06:00" (UTC). (required) |
| `--end` | the last execution date, as --start. (required) |
| `--every` | the interval between dates: a number and a unit (second, minute, hour, day, week, month, year), "1 day" by default. (default `1 day`) |
| `--var` | a run variable, key=value (repeatable). |
| `--run` | start it at once (otherwise: mage backfills run). |

**A run for each day of January, not started yet**

```bash
$ mage backfills create demo example_pipeline --name january --start 2026-01-01 --end 2026-01-31
Created backfill january (id 1) of example_pipeline: 31 runs, 2026-01-01T00:00 to 2026-01-31T00:00, every 1 day.
Not started: mage backfills run <project> 1 starts it.
```

## mage backfills list

List the project's backfills: range, interval, status and their runs by status.

```text
mage backfills list [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `--pipeline` | only this pipeline's backfills. |
| `--json` | print JSON (documented keys) instead of a table. |

**The project's backfills and their runs**

```bash
$ mage backfills list demo
ID  PIPELINE          NAME     STATUS       FROM              TO                EVERY  RUNS
1   example_pipeline  january  not started  2026-01-01T00:00  2026-01-31T00:00  1 day
```

## mage backfills run

Start a backfill: its runs are created, and the server's scheduler runs them.

```text
mage backfills run [OPTIONS] PROJECT_PATH BACKFILL
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `BACKFILL` | the backfill, by id or by name. (required) |

## mage golden compare

Compare a run with `golden/<pipeline>.yaml:` each block equal or different (rows, columns, values), and each effect count. Exits with 1 when anything differs.

```text
mage golden compare [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | id of the pipeline run; the latest completed one by default. |
| `--ordered, --no-ordered` | count a different row order as different. |
| `--json` | print the comparison as JSON. |

**Compare the last run with them**

```bash
$ mage golden compare demo example_pipeline
example_pipeline: run 2 against the golden file (recorded from run 2).
  export_titanic_clean    equal
  fill_in_missing_values  equal
  load_titanic            equal
Equal.
```

## mage golden record

Write `golden/<pipeline>.yaml` from a completed run: a fingerprint of each block's outputs and the counts of the effect probes the file declares.

```text
mage golden record [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | id of the pipeline run; the latest completed one by default. |

**Record run 2 as the expected outputs**

```bash
$ mage golden record demo example_pipeline
golden/example_pipeline.yaml: run 2, 3 blocks, 2 outputs, 0 effects.
```

## mage health

Show how a pipeline is doing: its runs over 30 days (a strip of statuses, success rates, p50 and p95 durations), the blocks that failed with their last error, and its triggers; a dashboard that refreshes itself. Exits with 3 when the pipeline is failing or degraded (--once, --json), for cron and CI.

```text
mage health [OPTIONS] PROJECT_PATH PIPELINE
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE` | the pipeline. (required) |
| `--once` | print the dashboard as text, once. |
| `--json` | print it as JSON (documented keys). |
| `--light` | colors for a light terminal. |

**How a pipeline is doing, as text (exit 3 when failing or degraded)**

```bash
$ mage health demo example_pipeline --once
example_pipeline: HEALTHY

Runs (oldest to newest; + completed, x failed, > running, / cancelled):
  ++
Last 30 days: 2 runs, 2 completed, 0 failed, 0 cancelled; 0 running now
Success: 100% over 7 days, 100% over 30 days
Duration: p50 1s, p95 1s
Last success: 2026-12-08T05:08:18Z

Failing blocks (30 days):
  none

Triggers:
  Command line (api, -, inactive)
```

## mage init

Initialize MageML project. In a folder that exists, such as the current one (mage init .), it creates the files a project needs and leaves the folder's own as they are.

```text
mage init [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to be created. (required) |
| `--project-type` | type of project to create, options are main, sub, or standalone (default `standalone`) |
| `--cluster-type` | type of instance to create for workspace management |
| `--project-uuid` | project uuid for the new project |

**Create a project**

```bash
$ mage init demo
Initialized MageML project at /home/me/projects/demo
```

**Make a project of the current folder; its own files stay as they are**

```bash
$ mage init .
```

## mage logs

Print a run's logs, its blocks' and the scheduler's, in time order, every line in full; with filters by block, level and text, and -f to follow a run that is going on.

```text
mage logs [OPTIONS] PROJECT_PATH RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `RUN_ID` | the pipeline run id (mage runs list). (required) |
| `--block` | only this block's lines. |
| `--level` | only lines at this level or above: debug, info, warning, error or critical. |
| `--grep` | only lines whose message has this text (any case). |
| `--tail` | only the last this many lines. |
| `--follow, -f` | keep printing new lines until the run finishes. |
| `--json` | print JSON lines (time, level, block, message) instead of text. |

**A run of mage run printed to the terminal; a scheduled run's logs print here**

```bash
$ mage logs demo 2
Run 2 has no log lines: it ran with mage run, which prints to the terminal.
```

**The errors of a scheduled run, as the server wrote them**

```bash
$ mage logs shop 51 --level error
2026-12-08 04:30:26 ERROR    load_sales: KeyError: 'store'
```

## mage openapi

Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables.

```text
mage openapi [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline whose API triggers it describes. (required) |
| `--output` | write it to this file, not stdout. |
| `--server-url` | the server's base URL in the document. (default `/`) |

**Describe a pipeline's API triggers**

```bash
$ mage openapi demo example_pipeline
{
  "openapi": "3.1.0",
  "info": {
    "title": "example_pipeline triggers",
    "version": "1"
  },
  "servers": [
    {
      "url": "/"
    }
  ],
  "paths": {
    "/api/pipeline_schedules/1/api_trigger": {
      "post": {
        "operationId": "run_example_pipeline_1",
        "summary": "Run example_pipeline (Command line)",
        "description": "Runs started with mage run.",
        "security": [
          {
            "triggerToken": []
          }
        ],
        "requestBody": {
          "content": {
            "application/json": {
              "schema": {
                "type": "object",
                "properties": {
                  "pipeline_run": {
                    "type": "object",
                    "properties": {
                      "variables": {
                        "type": "object",
                        "properties": {},
                        "additionalProperties": true
                      }
                    }
                  }
                }
              }
```

## mage outputs list

List each block's stored outputs for a run: type, rows and columns. Run with no outputs stored (an exporter that returns nothing) are left out.

```text
mage outputs list [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline's UUID. (required) |
| `--run` | id of the pipeline run; the latest completed one by default, else the editor's outputs. |
| `--json` | print as JSON. |

## mage outputs show

Show one stored output of a block: a table's columns and types, row count, statistics and first rows, or the value of an output that is not a table.

```text
mage outputs show [OPTIONS] PROJECT_PATH PIPELINE_UUID BLOCK_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline's UUID. (required) |
| `BLOCK_UUID` | the block's UUID. (required) |
| `--run` | id of the pipeline run; the latest completed one by default, else the editor's outputs. |
| `--output` | which output of the block (0 is the first). |
| `--rows` | how many rows of a table to print. (default `10`) |
| `--json` | print as JSON. |

## mage partitions

Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a partition is missing, queued, running, failed, stale (its code, or a declared upstream pipeline's same partition, changed after it ran) or done.

```text
mage partitions [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the partitioned pipeline. (required) |
| `--state` | only partitions in this state: missing, queued, running, failed, stale, done. |
| `--run` | queue runs of the missing, stale or failed partitions, or of a list (comma-separated). |
| `--accept-code` | mark these stale partitions (stale, or a comma-separated list) done with the current code, without running them. |

## mage pipelines graph

Draw a pipeline's blocks in layers, each with the blocks it waits for, colored by type or, with --status, by how they ended in the last run.

```text
mage pipelines graph [OPTIONS] [PROJECT_PATH] PIPELINE
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `PIPELINE` | the pipeline. (required) |
| `--status` | color the blocks by the last run's statuses. |
| `--json` | print JSON (documented keys). |

**The blocks in layers, each with the blocks it waits for**

```bash
$ mage pipelines graph demo example_pipeline
example_pipeline  python · 3 blocks · 3 layers

  1 ┬ ◆ load_titanic            loader · python
    │
  2 ┼ ◆ fill_in_missing_values  transformer · python  ← load_titanic
    │
  3 ┴ ◆ export_titanic_clean    exporter · python     ← fill_in_missing_values
```

## mage pipelines list

List a project's pipelines: type, blocks, triggers (active of all) and the last run.

```text
mage pipelines list [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `--json` | print JSON (documented keys). |

**The project's pipelines, their triggers and last runs**

```bash
$ mage pipelines list demo
PIPELINE          TYPE    BLOCKS  TRIGGERS  LAST RUN
example_pipeline  python  3       -         never ran
```

## mage pipelines show

Show a pipeline: its blocks with what each waits for, the settings its runs use (retries, concurrency, executor, each block's own) with where each is set, its global variables, its triggers, its last runs and the editor's address for it.

```text
mage pipelines show [OPTIONS] [PROJECT_PATH] PIPELINE
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `PIPELINE` | the pipeline. (required) |
| `--port` | the server's port, for the editor's address. (default `6789`) |
| `--json` | print JSON (documented keys). |

**A pipeline's blocks, variables, triggers and last runs**

```bash
$ mage pipelines show demo example_pipeline
example_pipeline (python, 3 blocks)
Editor: http://localhost:6789/pipelines/example_pipeline/edit

BLOCK                   TYPE           LANGUAGE  UPSTREAM
load_titanic            data_loader    python    -
fill_in_missing_values  transformer    python    load_titanic
export_titanic_clean    data_exporter  python    fill_in_missing_values

Global variables
  none

Triggers
  none

Last runs
  never ran
```

## mage pipelines validate

Check a pipeline, or every pipeline of the project, a line for each: every upstream block exists, no cycle, every block's type and language is one MageML runs, every block's file is there, Python files parse, and each Python or R block marks its function for its type (@data_loader, ...); each problem with its fix. Exits with 1 when there is one.

```text
mage pipelines validate [OPTIONS] [PROJECT_PATH] [PIPELINE]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `PIPELINE` | the pipeline; every pipeline of the project when it is left out. |

**Check a pipeline before a run or a deploy (exit 1 when it has a problem)**

```bash
$ mage pipelines validate demo example_pipeline
✔ example_pipeline is valid: 3 blocks, every upstream block found, no cycle, every file there, every Python file parses.
```

**Check every pipeline of the project, in CI**

```bash
$ mage pipelines validate demo
✔ example_pipeline  3 blocks

1 pipeline, valid.
```

## mage preview

Preview what the pipeline's current code does to its data: the blocks that changed since a completed run, and those after them, run again on that run's stored inputs, and their outputs are compared with the run's (rows added, removed and changed by key). Exporters and sensors never run; SQL blocks on PostgreSQL or DuckDB write to a preview schema, never their own tables; so nothing reaches a destination.

```text
mage preview [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | the completed run to compare with; the latest by default. |
| `--key` | a block's key columns, as block=column,column; repeatable. (default `[]`) |
| `--json` | print the preview as JSON. |

## mage reproduce

Run a pipeline run again with the code it ran with (restored from its run record), its variables and its execution date, then compare every block's outputs with the original run's. The pipeline runs in full, so exporters write again.

```text
mage reproduce [OPTIONS] PROJECT_PATH PIPELINE_UUID RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `RUN_ID` | id of the pipeline run to reproduce. (required) |
| `--yes, -y` | run without asking first. |
| `--report` | also write the result as JSON here. |
| `--keep, --no-keep` | keep the restored copy of the project. |

## mage reproduce-run

> [!NOTE]
> Used by MageML itself; not meant to be run by hand.

The second half of `mage reproduce`, run in the restored copy of the project.

```text
mage reproduce-run [OPTIONS] PROJECT_PATH PIPELINE_UUID RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the restored project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `RUN_ID` | id of the original pipeline run. (required) |
| `--report` | where to write the new run id. (required) |

## mage run

Run a pipeline here, without the server: each block as it starts and ends, then the seconds and tests of each. Exits with 1 when a block or a test fails. Ctrl+C stops the block that runs, with the programs it started, and exits with 130.

```text
mage run [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project that contains the pipeline; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline to be run. (required) |
| `--test, --no-test` | run each block's tests, as triggered runs do; --no-test skips them. (default `True`) |
| `--block-uuid` | uuid of the block to be run. |
| `--execution-partition` |   |
| `--executor-type` |   |
| `--callback-url` |   |
| `--block-run-id` |   |
| `--pipeline-run-id` |   |
| `--runtime-vars` | specify runtime variables. These will overwrite the pipeline global variables. |
| `--skip-sensors, --no-skip-sensors` | specify if the sensors should be skipped. |
| `--template-runtime-configuration` | runtime configuration of data integration block runs. |
| `--max-parallel` | most stages that run at once (default: the pipeline's block_run_limit, else no limit). |
| `--clean-after-success, --no-clean-after-success` | remove the outputs the run stored once it succeeds (a failed run keeps them for debugging); by default as clean_after_success in the pipeline's metadata.yaml says. |
| `--var` | a runtime variable, key=value; repeat for more. Values that read as JSON keep their type (2, true, [1, 2]); others are text. Overrides --runtime-vars. |
| `--record, --no-record` | record the run as a pipeline run of the "Command line" trigger when it ends, with its run record, for mage run-diff and mage reproduce. (default `True`) |
| `--retry, --no-retry` | retry a failed block as its retry_config says, as triggered runs do; --no-retry runs each block once. (default `True`) |

**Run a pipeline, with its blocks' tests**

```bash
$ mage run demo example_pipeline
[1/3] load_titanic
--------------------------------------------------------------
load_titanic: 1/1 tests passed.
[1/3] load_titanic done in 1.4 s, 1/1 tests passed
[2/3] fill_in_missing_values
--------------------------------------------------------------
fill_in_missing_values: 1/1 tests passed.
[2/3] fill_in_missing_values done in 0.01 s, 1/1 tests passed
[3/3] export_titanic_clean
[3/3] export_titanic_clean done in 0.00 s
Block                      Seconds  Tests
load_titanic                  1.43  1/1 passed
fill_in_missing_values        0.01  1/1 passed
export_titanic_clean          0.00  -
2 tests in 3 blocks, all passed.
Recorded as pipeline run 1 (mage run-diff, mage reproduce).
Pipeline run completed.
```

**Run it again, inside the project's folder**

```bash
$ cd demo && mage run example_pipeline
[1/3] load_titanic
--------------------------------------------------------------
load_titanic: 1/1 tests passed.
[1/3] load_titanic done in 0.96 s, 1/1 tests passed
[2/3] fill_in_missing_values
--------------------------------------------------------------
fill_in_missing_values: 1/1 tests passed.
[2/3] fill_in_missing_values done in 0.01 s, 1/1 tests passed
[3/3] export_titanic_clean
[3/3] export_titanic_clean done in 0.00 s
Block                      Seconds  Tests
load_titanic                  0.96  1/1 passed
fill_in_missing_values        0.01  1/1 passed
export_titanic_clean          0.00  -
2 tests in 3 blocks, all passed.
Recorded as pipeline run 2 (mage run-diff, mage reproduce).
Pipeline run completed.
```

## mage run-diff

Compare what two runs of a pipeline ran with: code (with a diff of each changed file), Python, MageML and package versions, variables, and which blocks' outputs differ.

```text
mage run-diff [OPTIONS] PROJECT_PATH PIPELINE_UUID FIRST_RUN_ID SECOND_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `FIRST_RUN_ID` | id of the earlier pipeline run. (required) |
| `SECOND_RUN_ID` | id of the later pipeline run. (required) |
| `--json` | print the comparison as JSON. |

**What changed between two runs**

```bash
$ mage run-diff demo example_pipeline 1 2
Pipeline runs 1 and 2:
- Code: the same.
- Environment: the same.
- Variables: the same.
- Output of export_titanic_clean: same
- Output of fill_in_missing_values: same
- Output of load_titanic: same
```

## mage run-timeline

Show how long each block of a run waited, sat in the queue and ran.

```text
mage run-timeline [OPTIONS] PROJECT_PATH PIPELINE_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_RUN_ID` | the pipeline run. (required) |
| `--json` | print the timeline as JSON. |

**How long each block of run 1 waited and ran**

```bash
$ mage run-timeline demo 1
Run 1 of example_pipeline: completed, 1.5 s; blocks waited 0.1 s, queued 0.0 s, ran 1.2 s; no block ran for 0.3 s.
block                   status              waited    queued       ran
load_titanic            completed            0.1 s               1.2 s
fill_in_missing_values  completed            0.0 s               0.0 s
export_titanic_clean    completed            0.0 s               0.0 s
```

## mage runs cancel

Cancel a run that has not finished, as the UI's Cancel does: its jobs stop.

```text
mage runs cancel [OPTIONS] PROJECT_PATH RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `RUN_ID` | the pipeline run id (mage runs list). (required) |

**Cancel a run that has not finished**

```bash
$ mage runs cancel demo 1
Run 1 cancelled (it was initial).
```

## mage runs list

List a project's pipeline runs, newest first: pipeline, trigger, status, execution date, duration and the state of their blocks.

```text
mage runs list [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `--pipeline` | only this pipeline's runs. |
| `--status` | only runs in this status: initial, running, completed, failed or cancelled. |
| `--trigger` | only this trigger's runs (its id). |
| `--limit` | the newest this many runs. (default `20`) |
| `--json` | print JSON (documented keys) instead of text. |

**The newest runs, with their blocks' state**

```bash
$ mage runs list demo
ID  PIPELINE          TRIGGER       STATUS     EXECUTION DATE       DURATION  BLOCKS
2   example_pipeline  Command line  completed  2026-12-08 05:08:17  1s        3/3 done
1   example_pipeline  Command line  completed  2026-12-08 05:08:15  1s        3/3 done
```

**Failed runs of one pipeline, as JSON**

```bash
$ mage runs list demo --pipeline example_pipeline --status failed --json
{
  "runs": []
}
```

## mage runs retry

Run a run's blocks again, as the UI's Retry does: those that did not complete, or a block and those after it with --from-block. The server's scheduler runs them.

```text
mage runs retry [OPTIONS] PROJECT_PATH RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `RUN_ID` | the pipeline run id (mage runs list). (required) |
| `--from-block` | run this block and every block after it again; by default the blocks that did not complete. |

**A completed run has nothing to retry without --from-block**

```bash
$ mage runs retry demo 2
Run 2 completed: nothing to retry. --from-block runs a block and those after it again.
```

## mage runs show

Show a run: its trigger, status, times, each block run with its duration, and the error each failed block of a mage run raised.

```text
mage runs show [OPTIONS] PROJECT_PATH RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `RUN_ID` | the pipeline run id (mage runs list). (required) |
| `--json` | print JSON (documented keys) instead of text. |

**A run and each block run**

```bash
$ mage runs show demo 2
Run:        2
Pipeline:   example_pipeline
Trigger:    Command line (id 1)
Status:     completed
Execution:  2026-12-08T05:08:17Z
Started:    2026-12-08T05:08:17Z
Completed:  2026-12-08T05:08:18Z
Duration:   1s

BLOCK                   STATUS     STARTED              DURATION  ATTEMPT
load_titanic            completed  2026-12-08 05:08:17  1s        0
fill_in_missing_values  completed  2026-12-08 05:08:18  0s        0
export_titanic_clean    completed  2026-12-08 05:08:18  0s        0
```

## mage runs wait

Wait for a run to end, with its blocks' progress, and exit 0 when it completed, 1 when it failed or was cancelled: for scripts and CI after mage triggers run.

```text
mage runs wait [OPTIONS] PROJECT_PATH RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `RUN_ID` | the pipeline run id (mage runs list). (required) |
| `--timeout` | give up after this many seconds, with exit code 124. |

**Wait for a run to end (exit 0 completed, 1 failed, 124 past --timeout), with a progress bar on a terminal**

```bash
$ mage runs wait demo 2
Run 2 completed in 1s (3/3 blocks).
```

## mage secrets delete

Delete a secret. Blocks that read it fail until it is set again.

```text
mage secrets delete [OPTIONS] PROJECT_PATH NAME
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `NAME` | the secret's name, as blocks ask for it. (required) |
| `--yes` | delete without asking. |

**Delete a secret without the question**

```bash
$ mage secrets delete demo api_key --yes
Deleted secret api_key.
```

## mage secrets list

List the project's secrets by name, with when each was set. Values are not shown.

```text
mage secrets list [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `--json` | print JSON (names and times) instead of a table. |

**The project's secrets by name; values are never shown**

```bash
$ mage secrets list demo
NAME     SET AT
api_key  2026-12-08T09:40:00Z
```

## mage secrets set

Set a secret: the value from standard input (echo "$TOKEN" | mage secrets set ...), the hidden prompt, or --value. A secret of the same name is replaced.

```text
mage secrets set [OPTIONS] PROJECT_PATH NAME
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `NAME` | the secret's name, as blocks ask for it. (required) |
| `--value` | the value (it stays in the shell's history: prefer standard input or the prompt). |

**A secret from standard input (the value stays out of the shell's history)**

```bash
$ echo "$WAREHOUSE_TOKEN" | mage secrets set demo warehouse_token
Set secret warehouse_token (40 characters).
```

**From --value, in a script**

```bash
$ mage secrets set demo api_key --value demo-key
The value given with --value stays in the shell's history; standard input or the prompt does not.
Set secret api_key (8 characters).
```

## mage start

Start the MageML server and UI.

```text
mage start [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to be loaded. |
| `--host` | the address to answer on: localhost (this machine only) by default, every interface in a container; 0.0.0.0 answers other machines. MAGE_LISTEN_ADDRESS sets the default. |
| `--port` | specify the port. (default `6789`) |
| `--manage-instance` |   (default `0`) |
| `--dbt-docs-instance` |   (default `0`) |
| `--instance-type` | specify the instance type. (default `server_and_scheduler`) |
| `--project-type` | create project of this type if does not exist, options are main, sub, or standalone (default `standalone`) |
| `--cluster-type` | type of instance to create for workspace management |
| `--project-uuid` | set project uuid for the repo that is being started |

## mage triggers create

Create a trigger for a pipeline from options, or every trigger of a YAML file in the form of triggers.yaml. It is created inactive unless --status active: mage triggers on starts it. The API's checks apply (the cron, run variables, after-run loops).

```text
mage triggers create [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline the trigger runs. (required) |
| `--name` | the trigger's name, unique in its pipeline. |
| `--schedule` | how often: @once, @hourly, @daily, @weekly, @monthly, @always_on, or a cron of five fields ("0 6 * * *"). |
| `--type` | time (on a schedule), api (by a request to its URL) or event. (default `time`) |
| `--start` | the first run time, "2026-12-09 06:00" (UTC); now when not given. |
| `--status` | active or inactive (the default: turn it on with mage triggers on). (default `inactive`) |
| `--var` | a run variable, key=value (repeatable). |
| `--description` | what the trigger is for. |
| `--landing-time, --no-landing-time` | for @hourly to @monthly: finish runs by the schedule's time instead of starting at it. |
| `--file` | a YAML file of triggers in the form of triggers.yaml (triggers: [\{name, schedule_type, ...\}]). |

**A daily trigger, created inactive**

```bash
$ mage triggers create demo example_pipeline --name morning --schedule @daily --var region=north
Created trigger example_pipeline/morning (id 2, time, @daily, inactive).
It is inactive: mage triggers on <project> 2 starts it.
```

**Every trigger of a file in the form of triggers.yaml**

```bash
$ mage triggers create demo example_pipeline --file new_triggers.yaml
Created trigger example_pipeline/hourly_refresh (id 3, time, @hourly, inactive).
It is inactive: mage triggers on <project> 3 starts it.
```

## mage triggers edit

Change a trigger: its name, schedule, first run time, variables, description or landing time. Each change is printed before and after; mage triggers on and off change status.

```text
mage triggers edit [OPTIONS] PROJECT_PATH TRIGGER
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `TRIGGER` | the trigger, by id or by name. (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--name` | a new name. |
| `--schedule` | how often: @once, @hourly, @daily, @weekly, @monthly, @always_on, or a cron of five fields ("0 6 * * *"). |
| `--start` | the first run time, "2026-12-09 06:00" (UTC); now when not given. |
| `--var` | a run variable, key=value (repeatable); the given ones replace the trigger's variables. |
| `--description` | what the trigger is for. |
| `--landing-time, --no-landing-time` | for @hourly to @monthly: finish runs by the schedule's time instead of starting at it. |

**Change a trigger's schedule and variables**

```bash
$ mage triggers edit demo morning --schedule @hourly --var region=south
example_pipeline/morning schedule: @daily -> @hourly
example_pipeline/morning variables: {"region": "north"} -> {"region": "south"}
```

## mage triggers list

List a project's triggers: pipeline, name, type, schedule, status, next run (active time triggers) and the last run's status.

```text
mage triggers list [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--status` | only active or inactive triggers. |
| `--type` | only triggers of this type: time, api, event or after_run. |
| `--json` | print JSON (documented keys) instead of a table. |

**A project's triggers, with their next and last runs**

```bash
$ mage triggers list demo
ID  PIPELINE          NAME          TYPE  SCHEDULE  STATUS    NEXT RUN  LAST RUN
1   example_pipeline  Command line  api             inactive            completed (run 2)
```

## mage triggers off

Turn triggers off (inactive): no new runs start; runs in progress go on.

```text
mage triggers off [OPTIONS] PROJECT_PATH TRIGGERS...
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `TRIGGERS` | triggers by id, or by name (with --pipeline when two pipelines share it). (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--yes` | change several triggers without asking. |

**Turn a trigger off (several at once ask first; --yes does not)**

```bash
$ mage triggers off demo 1
example_pipeline/Command line is already inactive.
```

## mage triggers on

Turn triggers on (active): the scheduler runs them from its next pass.

```text
mage triggers on [OPTIONS] PROJECT_PATH TRIGGERS...
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `TRIGGERS` | triggers by id, or by name (with --pipeline when two pipelines share it). (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--yes` | change several triggers without asking. |

**Turn a trigger on by its name (or its id)**

```bash
$ mage triggers on demo nightly
example_pipeline/nightly: inactive -> active.
```

## mage triggers run

Start a run of the trigger now, as the UI's Run now does. The server's scheduler runs it; `mage runs show` follows it.

```text
mage triggers run [OPTIONS] PROJECT_PATH TRIGGER
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `TRIGGER` | the trigger, by id or by name. (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--var` | a run variable, key=value (repeatable). |

**Start a run now, as the UI's Run now does**

```bash
$ mage triggers run demo nightly
Run 1 of example_pipeline created (initial); the server's scheduler starts it.
```

## mage triggers show

Show one trigger: its schedule, status, next run, last run and whether it is in code.

```text
mage triggers show [OPTIONS] PROJECT_PATH TRIGGER
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `TRIGGER` | the trigger, by id or by name. (required) |
| `--pipeline` | only this pipeline's triggers. |
| `--json` | print JSON (documented keys) instead of a table. |

**One trigger, by id or name**

```bash
$ mage triggers show demo 1
Trigger:     Command line (id 1)
Pipeline:    example_pipeline
Type:        api
Schedule:
Status:      inactive
Start time:
Next run:
Last run:    completed (run 2, execution date 2026-12-08T05:08:17Z)
Defined in:  the database
Description: Runs started with mage run.
```

## mage tui

Every pipeline of the project at a glance, in the terminal: its state, last runs, 7-day success, p50 duration and triggers. Enter opens a pipeline's health, g its graph, r reads again, q quits.

```text
mage tui [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `--light` | colors for a light terminal. |

## mage variables list

List a pipeline's global variables with their values and types.

```text
mage variables list [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline's UUID. (required) |
| `--json` | print the variables as JSON. |

**A pipeline's global variables, with their types**

```bash
$ mage variables list demo example_pipeline
NAME        TYPE  VALUE
limit       int   500
store_code  str   042
```

## mage variables set

Set a global variable of a pipeline: a new one, or a new value. A variable with a declared type (variable_types) is checked against it.

```text
mage variables set [OPTIONS] PROJECT_PATH PIPELINE_UUID NAME VALUE
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline's UUID. (required) |
| `NAME` | the variable's name, as blocks read it from kwargs. (required) |
| `VALUE` | the value: JSON when it reads as JSON (42, true, null, [1, 2], \{"a": 1\}), text otherwise; quote it ("\"042\"") to keep a number as text. (required) |

**A number, a flag and a list; text otherwise**

```bash
$ mage variables set demo example_pipeline limit 500
Set example_pipeline.limit = 500 (int).
```

**Keep a number as text by quoting it**

```bash
$ mage variables set demo example_pipeline store_code '"042"'
Set example_pipeline.store_code = 042 (str).
```

## mage variables unset

Remove a global variable of a pipeline. Blocks that read it get None.

```text
mage variables unset [OPTIONS] PROJECT_PATH PIPELINE_UUID NAME
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | the pipeline's UUID. (required) |
| `NAME` | the variable's name, as blocks read it from kwargs. (required) |

**Remove one**

```bash
$ mage variables unset demo example_pipeline limit
Unset example_pipeline.limit.
```

## mage verify-fusion

Run a pipeline block by block, then with block fusion, and compare every block's stored outputs. Names the first block whose output differs. Both runs execute the whole pipeline, so exporters write twice.

```text
mage verify-fusion [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--runtime-vars` | specify runtime variables. These will overwrite the pipeline global variables. |
| `--yes, -y` | run without asking first. |
| `--report` | also write the result as JSON here. |
| `--exact, --no-exact` | count floats that differ only by rounding as a difference. |

**Check that fused blocks give the outputs they give one by one**

```bash
$ mage verify-fusion demo example_pipeline --yes
Verify fusion: block by block: pipeline run 3.
Verify fusion: fused: pipeline run 4.
Stage 1: load_titanic -> fill_in_missing_values -> export_titanic_clean
  load_titanic            same
  fill_in_missing_values  same
  export_titanic_clean    same
Fusion verified: every output is the same. (Verify fusion: block by block completed, Verify fusion: fused completed)
INFO:example_pipeline/2/20261208T030920_751247:{"cpu": 2.1025390625, "cpu_total": 14, "cpu_usage": 0.15018136160714285, "memory": 16099.75, "memory_total": 24576.0, "memory_usage": 0.6551005045572916, "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Pipeline example_pipeline for run 3 in schedule 2 is alive.", "timestamp": 1796699360.83604, "uuid": "ad6580d18cb84de0961964a8320babde"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Execute PipelineRun 3, BlockRun 7: pipeline example_pipeline block load_titanic", "timestamp": 1796699361.16221, "uuid": "19d857cd504f4b8da7f0b0bf67667e78"}
INFO:example_pipeline/2/20261208T030920_751247/load_titanic:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_loader", "level": "INFO", "message": "Start executing block with BlockExecutor.", "timestamp": 1796699361.166444, "uuid": "f700f39526ec4f6080c82030181f5e81"}
INFO:example_pipeline/2/20261208T030920_751247/load_titanic:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_loader", "level": "INFO", "message": "--------------------------------------------------------------", "timestamp": 1796699361.80801, "uuid": "bf94a56844254834940fa7ae4066e7f8"}
INFO:example_pipeline/2/20261208T030920_751247/load_titanic:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_loader", "level": "INFO", "message": "1/1 tests passed.", "timestamp": 1796699361.808138, "uuid": "3e45ee9709114fc0974dfede3ddbed00"}
INFO:example_pipeline/2/20261208T030920_751247/load_titanic:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_loader", "level": "INFO", "message": "Finish executing block with BlockExecutor.", "timestamp": 1796699361.813727, "uuid": "48613fd7f3724071b084b707b91640b9"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 7, "block_uuid": "load_titanic", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "BlockRun 7 (block_uuid: load_titanic) completes.", "timestamp": 1796699361.816195, "uuid": "f8c7649e406448369aee65649671da06"}
INFO:example_pipeline/2/20261208T030920_751247:{"cpu": 2.1025390625, "cpu_total": 14, "cpu_usage": 0.15018136160714285, "memory": 16076.703125, "memory_total": 24576.0, "memory_usage": 0.6541627248128256, "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Pipeline example_pipeline for run 3 in schedule 2 is alive.", "timestamp": 1796699361.945218, "uuid": "3b0d8b7b69b241c5a7d6d0bf8a783ebf"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Execute PipelineRun 3, BlockRun 8: pipeline example_pipeline block fill_in_missing_values", "timestamp": 1796699362.268898, "uuid": "477f369f57ed4f91afb2cd51e23fdd92"}
INFO:example_pipeline/2/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "transformer", "level": "INFO", "message": "Start executing block with BlockExecutor.", "timestamp": 1796699362.272785, "uuid": "c9c07677d24644a686b7787ec46a5d1b"}
INFO:example_pipeline/2/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "transformer", "level": "INFO", "message": "--------------------------------------------------------------", "timestamp": 1796699362.55908, "uuid": "f46c092d27b747038284277c78f71104"}
INFO:example_pipeline/2/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "transformer", "level": "INFO", "message": "1/1 tests passed.", "timestamp": 1796699362.559173, "uuid": "6262ca4e14a948b1a07c13c2a4a58915"}
INFO:example_pipeline/2/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "transformer", "level": "INFO", "message": "Finish executing block with BlockExecutor.", "timestamp": 1796699362.564267, "uuid": "765bbf81f62d412ebef046bec66adffd"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 8, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "BlockRun 8 (block_uuid: fill_in_missing_values) completes.", "timestamp": 1796699362.566498, "uuid": "ec9efcb17608454fa75ba1d719eca883"}
INFO:example_pipeline/2/20261208T030920_751247:{"cpu": 2.1025390625, "cpu_total": 14, "cpu_usage": 0.15018136160714285, "memory": 16082.265625, "memory_total": 24576.0, "memory_usage": 0.6543890635172526, "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Pipeline example_pipeline for run 3 in schedule 2 is alive.", "timestamp": 1796699362.682946, "uuid": "a269c7d04c874d468c8d004060d89571"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 9, "block_uuid": "export_titanic_clean", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Execute PipelineRun 3, BlockRun 9: pipeline example_pipeline block export_titanic_clean", "timestamp": 1796699362.997545, "uuid": "13999934662441679232e0d8b0112fad"}
INFO:example_pipeline/2/20261208T030920_751247/export_titanic_clean:{"block_run_id": 9, "block_uuid": "export_titanic_clean", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_exporter", "level": "INFO", "message": "Start executing block with BlockExecutor.", "timestamp": 1796699363.001408, "uuid": "d161d153b6cc4d31a3f4227e3a294a97"}
INFO:example_pipeline/2/20261208T030920_751247/export_titanic_clean:{"block_run_id": 9, "block_uuid": "export_titanic_clean", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "block_type": "data_exporter", "level": "INFO", "message": "Finish executing block with BlockExecutor.", "timestamp": 1796699363.25131, "uuid": "603b212afce546fbbf26caada44c1446"}
INFO:example_pipeline/2/20261208T030920_751247:{"block_run_id": 9, "block_uuid": "export_titanic_clean", "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "BlockRun 9 (block_uuid: export_titanic_clean) completes.", "timestamp": 1796699363.253683, "uuid": "58f3c9fa9afe4d8ba082129b545e4f09"}
INFO:example_pipeline/2/20261208T030920_751247:{"cpu": 2.1025390625, "cpu_total": 14, "cpu_usage": 0.15018136160714285, "memory": 16120.0, "memory_total": 24576.0, "memory_usage": 0.6559244791666666, "pipeline_run_id": 3, "pipeline_schedule_id": 2, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Pipeline example_pipeline for run 3 in schedule 2 is alive.", "timestamp": 1796699363.366609, "uuid": "bc675b282eeb409b8accb2c0aad6c8fb"}
INFO:example_pipeline/3/20261208T030920_751247:{"cpu": 2.1025390625, "cpu_total": 14, "cpu_usage": 0.15018136160714285, "memory": 16119.65625, "memory_total": 24576.0, "memory_usage": 0.6559104919433594, "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "level": "INFO", "message": "Pipeline example_pipeline for run 4 in schedule 3 is alive.", "timestamp": 1796699363.375929, "uuid": "d7d51685e2b9470a84e98d7c460c7060"}
INFO:example_pipeline/3/20261208T030920_751247:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "level": "INFO", "message": "Execute PipelineRun 4, BlockRun 10: pipeline example_pipeline block load_titanic, in stage 4_10", "timestamp": 1796699363.703551, "uuid": "96257d4af65c40d2b4ad2d77782e8bc2"}
INFO:example_pipeline/3/20261208T030920_751247/load_titanic:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "data_loader", "level": "INFO", "message": "Start executing block with BlockExecutor.", "timestamp": 1796699363.704451, "uuid": "991add647bba412198e17bb44aee819e"}
INFO:example_pipeline/3/20261208T030920_751247/load_titanic:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "data_loader", "level": "INFO", "message": "--------------------------------------------------------------", "timestamp": 1796699364.330298, "uuid": "dcfa3802af1140c7abafb5a29c05fb1d"}
INFO:example_pipeline/3/20261208T030920_751247/load_titanic:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "data_loader", "level": "INFO", "message": "1/1 tests passed.", "timestamp": 1796699364.330399, "uuid": "eb96eea99dc04031bb946e1af83ef822"}
INFO:example_pipeline/3/20261208T030920_751247/load_titanic:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "data_loader", "level": "INFO", "message": "Finish executing block with BlockExecutor.", "timestamp": 1796699364.335411, "uuid": "247d199e1a3a4e8689457c58e1828761"}
INFO:example_pipeline/3/20261208T030920_751247:{"block_run_id": 10, "block_uuid": "load_titanic", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "level": "INFO", "message": "BlockRun 10 (block_uuid: load_titanic) completes.", "timestamp": 1796699364.337435, "uuid": "9a1cb8e27e4d486dbb9d88210c2a5623"}
INFO:example_pipeline/3/20261208T030920_751247:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "level": "INFO", "message": "Execute PipelineRun 4, BlockRun 11: pipeline example_pipeline block fill_in_missing_values, in stage 4_10", "timestamp": 1796699364.362031, "uuid": "d297fde35a764132a6760d718e9a45b3"}
INFO:example_pipeline/3/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "transformer", "level": "INFO", "message": "Start executing block with BlockExecutor.", "timestamp": 1796699364.362797, "uuid": "0fd80d53d8c8428ebc9e30a67c1bb1a4"}
INFO:example_pipeline/3/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "transformer", "level": "INFO", "message": "--------------------------------------------------------------", "timestamp": 1796699364.371215, "uuid": "8413767cafb54d7da3bf975e4aeeb86e"}
INFO:example_pipeline/3/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "transformer", "level": "INFO", "message": "1/1 tests passed.", "timestamp": 1796699364.371279, "uuid": "6b70ce727ff2468c9ee34e279df8fdeb"}
INFO:example_pipeline/3/20261208T030920_751247/fill_in_missing_values:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "block_type": "transformer", "level": "INFO", "message": "Finish executing block with BlockExecutor.", "timestamp": 1796699364.371612, "uuid": "c4b25c9ea1d74a85a3725afc41f198e1"}
INFO:example_pipeline/3/20261208T030920_751247:{"block_run_id": 11, "block_uuid": "fill_in_missing_values", "pipeline_run_id": 4, "pipeline_schedule_id": 3, "pipeline_uuid": "example_pipeline", "stage": "4_10", "level": "INFO", "message": "BlockRun 11 (block_uuid: fill_in_missing_values) completes.", "timestamp": 1796699364.372735, "uuid": "cc915fa893cf476a8f1378b91979a037"}
```
