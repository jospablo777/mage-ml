# CLI reference

*Every mage command: what it does, its options and examples.*

Every command of the `mage` CLI, by what it is for. `mage help <command>` and
`mage <command> --help` show the same reference in the terminal, with the examples.
In a uv project, run them as `uv run mage ...`. `mage help <group>`, such as
`mage help triggers`, lists the commands of a group.

Every command that works on a project takes it in three ways: as its first argument
(`mage run shop sales`), with `--project` (`mage run --project shop sales`), or not at
all inside the project's folder (`mage run sales`).

When a command fails, the error says what went wrong and what to run next, then
links the command's help and its section of this reference:

```text
$ mage triggers shw my_project
✖ mage triggers: No command shw. Did you mean: show?
  → help: mage help triggers
  → docs: https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli/projects-and-runs.md#mage-triggers-create
```

Errors are red, warnings yellow and hints dim on a terminal; `NO_COLOR=1` or a pipe
turns colors off.

## How `mage` runs

`mage` is a Rust program (the `mageml-cli` package, installed with MageML). It answers
help, and the commands that read state, itself, in milliseconds; every other command
goes to the Python CLI with its arguments, output and exit code unchanged.

| Variable | What it does |
| --- | --- |
| `MAGE_CLI=python` | Run every command in the Python CLI, without the Rust front end |
| `MAGE_CLI_PYTHON` | The Python interpreter the front end hands commands to; `mage` sets it to the one MageML is installed in |

`mage --version` (or `-V`) prints the version of MageML, and `mage-cli --cli-version` the front end's.

### How a command runs

```mermaid
flowchart LR
  you(["mage &lt;command&gt;"]) --> launcher["mage launcher<br/>(Python start, 1 ms of imports)"]
  launcher -->|"help, pipelines, triggers, runs, logs,<br/>health, status, doctor, config, tui"| rust["mage-cli (Rust)<br/>answers in about 4 ms"]
  launcher -->|"run, start, contracts, exports,<br/>apps, reports, ..."| python["Python CLI<br/>runs your code"]
  rust --> db[("metadata database<br/>SQLite or PostgreSQL")]
  rust --> files["project files<br/>and run logs"]
  rust -. "a setting only Python resolves" .-> python
```

## [Projects and runs](projects-and-runs.md)

Create a project, start the server, run pipelines and look into their runs.

- `mage agents check`: Check that a project's skills and AGENTS.md section are those of the installed MageML: each skill current, outdated, edited, missing or retired, in every folder the install wrote, and copies in other skills folders it did not write. Exits with 1 when one is not current.
- `mage agents install`: Put this MageML's skills for coding agents in a project: one folder each in .agents/skills/ (and every other --skills-dir), in the open Agent Skills format, and a section of AGENTS.md (and every other --instructions-file) that says where they are and what each is for. Run it again after an upgrade: skills you edited stay unless --force. A folder or file left out of a later install loses what MageML wrote there.
- `mage agents list`: List the skills this MageML ships for coding agents, with what each is for.
- `mage agents pack`: Zip each skill this MageML ships, one file per skill with its folder inside, for agent apps that take skills as uploads instead of reading a project's folder.
- `mage approvals`: List the block runs that wait for an approval.
- `mage approve`: Approve a block run that waits for an approval, or reject it with --reject.
- `mage backfills cancel`: Cancel a backfill: its runs not yet finished are cancelled; finished ones stay.
- `mage backfills create`: Create a backfill: a run of the pipeline for each date from --start to --end, every --every. It says how many runs that is; --run starts them, otherwise mage backfills run does. Each run gets the date as execution_date (and ds, hr) in its variables.
- `mage backfills list`: List the project's backfills: range, interval, status and their runs by status.
- `mage backfills run`: Start a backfill: its runs are created, and the server's scheduler runs them.
- `mage golden compare`: Compare a run with `golden/<pipeline>.yaml:` each block equal or different (rows, columns, values), and each effect count. Exits with 1 when anything differs.
- `mage golden record`: Write `golden/<pipeline>.yaml` from a completed run: a fingerprint of each block's outputs and the counts of the effect probes the file declares.
- `mage health`: Show how a pipeline is doing: its runs over 30 days (a strip of statuses, success rates, p50 and p95 durations), the blocks that failed with their last error, and its triggers; a dashboard that refreshes itself. Exits with 3 when the pipeline is failing or degraded (--once, --json), for cron and CI.
- `mage init`: Initialize MageML project. In a folder that exists, such as the current one (mage init .), it creates the files a project needs and leaves the folder's own as they are.
- `mage logs`: Print a run's logs, its blocks' and the scheduler's, in time order, every line in full; with filters by block, level and text, and -f to follow a run that is going on.
- `mage openapi`: Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables.
- `mage outputs list`: List each block's stored outputs for a run: type, rows and columns. Run with no outputs stored (an exporter that returns nothing) are left out.
- `mage outputs show`: Show one stored output of a block: a table's columns and types, row count, statistics and first rows, or the value of an output that is not a table.
- `mage partitions`: Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a partition is missing, queued, running, failed, stale (its code, or a declared upstream pipeline's same partition, changed after it ran) or done.
- `mage pipelines graph`: Draw a pipeline's blocks in layers, each with the blocks it waits for, colored by type or, with --status, by how they ended in the last run.
- `mage pipelines list`: List a project's pipelines: type, blocks, triggers (active of all) and the last run.
- `mage pipelines show`: Show a pipeline: its blocks with what each waits for, the settings its runs use (retries, concurrency, executor, each block's own) with where each is set, its global variables, its triggers, its last runs and the editor's address for it.
- `mage pipelines validate`: Check a pipeline, or every pipeline of the project, a line for each: every upstream block exists, no cycle, every block's type and language is one MageML runs, every block's file is there, Python files parse, and each Python or R block marks its function for its type (@data_loader, ...); each problem with its fix. Exits with 1 when there is one.
- `mage preview`: Preview what the pipeline's current code does to its data: the blocks that changed since a completed run, and those after them, run again on that run's stored inputs, and their outputs are compared with the run's (rows added, removed and changed by key). Exporters and sensors never run; SQL blocks on PostgreSQL or DuckDB write to a preview schema, never their own tables; so nothing reaches a destination.
- `mage reproduce`: Run a pipeline run again with the code it ran with (restored from its run record), its variables and its execution date, then compare every block's outputs with the original run's. The pipeline runs in full, so exporters write again.
- `mage run`: Run a pipeline here, without the server: each block as it starts and ends, then the seconds and tests of each. Exits with 1 when a block or a test fails. Ctrl+C stops the block that runs, with the programs it started, and exits with 130.
- `mage run-diff`: Compare what two runs of a pipeline ran with: code (with a diff of each changed file), Python, MageML and package versions, variables, and which blocks' outputs differ.
- `mage run-timeline`: Show how long each block of a run waited, sat in the queue and ran.
- `mage runs cancel`: Cancel a run that has not finished, as the UI's Cancel does: its jobs stop.
- `mage runs list`: List a project's pipeline runs, newest first: pipeline, trigger, status, execution date, duration and the state of their blocks.
- `mage runs retry`: Run a run's blocks again, as the UI's Retry does: those that did not complete, or a block and those after it with --from-block. The server's scheduler runs them.
- `mage runs show`: Show a run: its trigger, status, times, each block run with its duration, and the error each failed block of a mage run raised.
- `mage runs wait`: Wait for a run to end, with its blocks' progress, and exit 0 when it completed, 1 when it failed or was cancelled: for scripts and CI after mage triggers run.
- `mage secrets delete`: Delete a secret. Blocks that read it fail until it is set again.
- `mage secrets list`: List the project's secrets by name, with when each was set. Values are not shown.
- `mage secrets set`: Set a secret: the value from standard input (echo "$TOKEN" | mage secrets set ...), the hidden prompt, or --value. A secret of the same name is replaced.
- `mage start`: Start the MageML server and UI.
- `mage triggers create`: Create a trigger for a pipeline from options, or every trigger of a YAML file in the form of triggers.yaml. It is created inactive unless --status active: mage triggers on starts it. The API's checks apply (the cron, run variables, after-run loops).
- `mage triggers edit`: Change a trigger: its name, schedule, first run time, variables, description or landing time. Each change is printed before and after; mage triggers on and off change status.
- `mage triggers list`: List a project's triggers: pipeline, name, type, schedule, status, next run (active time triggers) and the last run's status.
- `mage triggers off`: Turn triggers off (inactive): no new runs start; runs in progress go on.
- `mage triggers on`: Turn triggers on (active): the scheduler runs them from its next pass.
- `mage triggers run`: Start a run of the trigger now, as the UI's Run now does. The server's scheduler runs it; `mage runs show` follows it.
- `mage triggers show`: Show one trigger: its schedule, status, next run, last run and whether it is in code.
- `mage tui`: Every pipeline of the project at a glance, in the terminal: its state, last runs, 7-day success, p50 duration and triggers. Enter opens a pipeline's health, g its graph, r reads again, q quits.
- `mage variables list`: List a pipeline's global variables with their values and types.
- `mage variables set`: Set a global variable of a pipeline: a new one, or a new value. A variable with a declared type (variable_types) is checked against it.
- `mage variables unset`: Remove a global variable of a pipeline. Blocks that read it get None.
- `mage verify-fusion`: Run a pipeline block by block, then with block fusion, and compare every block's stored outputs. Names the first block whose output differs. Both runs execute the whole pipeline, so exporters write twice.

## [Environments](environments.md)

The Python workers, R and Rust environments blocks run in, and the disk they use.

- `mage r add`: Add R packages to an R environment, once its rproject.toml resolves, and install them.
- `mage r init`: Create an R environment with rv and install its packages: the project's default in `<project>/r`, or a named one in `<project>/r_environments/<name>` with --environment.
- `mage r setup`: Check the tools R blocks need, R, rv and rig, and print how to install the missing ones.
- `mage r status`: Check that R blocks can run: the R version, the library and the packages MageML needs.
- `mage r sync`: Install the packages of an R environment, as rv.lock pins them.
- `mage rust add`: Add crates to a Rust environment, once its Cargo.toml resolves (cargo metadata).
- `mage rust build`: Build every Rust block of the project, so runs start without compiling. Use it when deploying, or to compile the dependencies once.
- `mage rust init`: Create a Rust environment, the crates Rust blocks use: the project's default in `<project>/rust`, or a named one in `<project>/rust_environments/<name>` with --environment.
- `mage rust status`: Check that Rust blocks can build: cargo, rustc, the workspace and its crates.
- `mage storage clean`: Removes what can go: what a running build, run or worker holds is left.
- `mage storage show`: How much room each area takes, and how much of it can go.
- `mage workers assign`: Sets the Python worker of several blocks, or of a whole chain, at once.
- `mage workers list`: The project's Python workers and whether each is prepared for its lock.
- `mage workers new`: Adds a Python worker in `python_workers/<name>/` from a template, locked and prepared.
- `mage workers prepare`: Builds each worker's environment from its uv.lock (uv sync --locked).

## [Services, exports and sharing](services-and-sharing.md)

Run pipelines without MageML, move them between projects, and share apps, reports and tables.

- `mage apps`: List a project's data apps (`apps/<name>/app.yaml`), or run one at `http://127.0.0.1:<port>/` until Ctrl+C, with dataset() reading the project's data.
- `mage export compare`: What changed between two exports of a service: MageML, Python and uv, the packages of uv.lock, the models and the files, from their manifest.json. For a change review.
- `mage export service`: Export pipelines as a standalone Docker service: an HTTP API, schedules, run history and logs, without MageML. Writes a build context with a Dockerfile, compose.yaml and a README that shows how to run and call it.
- `mage export spark-stream`: Export a streaming pipeline to run on Spark Structured Streaming without MageML: its plan, the runner that starts and watches the query, the worker code and a Dockerfile.
- `mage project-export`: Export pipelines as one zip: each pipeline's folder (metadata.yaml, triggers.yaml, README), its blocks' files and the data contracts they name, with a manifest. io_config.yaml and secrets are not included.
- `mage project-import`: Import pipelines exported with mage project-export. Each file is new, the same as the project's, or different. With skip, the project's pipelines stay as they are and the import stops if it would change a block file the project has.
- `mage promote`: Propose a pipeline to another environment (environments.yaml); it waits there for an approval unless that project does not ask for one.
- `mage promotions`: List the promotions a project received, show one with its diff, or decide one.
- `mage reports`: List a project's reports (`reports/<name>/report.yaml`), show one's renders, or render one now.
- `mage service build`: Writes the build to `.mage/build/<name>/` and updates `services/<name>/service.lock`.
- `mage service call`: Runs a pipeline of the service and prints each block's status and the result.
- `mage service check`: What would stop the service from building, and what to know about it.
- `mage service ci`: Writes a GitHub Actions workflow that checks pull requests and deploys by rule.
- `mage service deploy`: Builds, deploys to the environment's target, waits for health, rolls back on failure.
- `mage service diff`: The service's files the repository changed since the deployed commit.
- `mage service export`: Writes the build context to a folder, for a team that builds elsewhere.
- `mage service list`: The project's services, their pipelines and where each is saved.
- `mage service logs`: A run's log, or with --engine the deployed engine's own log.
- `mage service migrate`: Moves the services of pipeline_services.yaml to their own folders.
- `mage service models`: Each model of the service: the version built, the registry's now, its challengers.
- `mage service new`: Creates `services/<name>/` with service.yaml and a dev environment.
- `mage service promote`: Makes a model version the one the service embeds, records who did it and when in `services/<name>/promotions.yaml`, and with --env deploys it (with the checks and the rollback of `mage service deploy`).
- `mage service rollback`: Runs the previous deployment of the environment again.
- `mage service rollout`: A model rollout's state, or pause, resume, promote or roll it back.
- `mage service run`: Runs the service on this machine's engine, without Docker, until Ctrl+C.
- `mage service runs`: The service's latest runs: status, source, duration and error.
- `mage service status`: Per environment: what runs, its health, and whether it is the repository version.
- `mage service test`: Runs the service's stream samples through its blocks, as deploy does first.
- `mage shares`: List the shares (shares.yaml) with their tables and recipients; `token` makes a recipient's token and prints its profile file (shown once); `revoke` removes a recipient's tokens.
- `mage spark-stream`: Run a streaming pipeline on Spark Structured Streaming over Spark Connect: its Kafka source, Python stream blocks (by the engine's own worker code) and Kafka sink. Positions live in the checkpoint. Prints the query's progress until it fails or Ctrl-C stops it.

## [Data and quality](data-and-quality.md)

Development data, example datasets, data contracts and monitors.

- `mage contract-check`: Check a block's stored output against its data contract. Exits with 1 when the output breaks it, 2 when the check cannot run.
- `mage contract-compat`: Compare a contract with its version at a git revision: the changes, which ones break what readers rely on, and whether the version number fits. Exits with 1 when a breaking change keeps the major version or a change keeps the version, 2 when the comparison cannot run.
- `mage contract-draft`: Draft a data contract from a block's stored output (run the block first): its columns, types and which columns have no missing values. Add ranges, allowed values and unique keys, then set the contract in the block's settings.
- `mage data sample`: Copies a masked sample of production tables to `.mage/dev_data/<name>/`.
- `mage examples amplitude-kafka`: Write events to a Kafka topic as Amplitude's Confluent Kafka REST destination does: each event as JSON, keyed by user_id.
- `mage examples amplitude-server`: Run a local Amplitude with a demo music app's events, for the Amplitude tutorials: the Export, Dashboard REST, Taxonomy, Annotations and Cohorts APIs, and the Batch Event Upload API that takes events and user properties, without an account.
- `mage examples amplitude-webhook`: Send events to a stream as Amplitude's Webhook destination does: one event per request, in Amplitude's event format, some sent again.
- `mage examples generate`: Send synthetic messages to a stream example's source.
- `mage examples retail`: Write a shop's customers and a year of orders into `<project>/data/shop` as Parquet, for the retail tutorials in Python, R, Rust and SQL.
- `mage examples stream`: Write a stream example into a project: its pipeline, files and a sample.
- `mage examples streams`: The stream examples there are, and what each teaches.
- `mage monitor-silence`: Silence a monitor's notifications for a while, a known failure being worked on. Its checks still run and fail_block still fails the block.
- `mage monitor-status`: Show a monitor's checks for the latest pipeline runs it watched.

## [Models and features](models.md)

Model releases and the Feast feature store.

- `mage feature-store compare`: What changed in the feature service since the signature was saved; 1 when anything did.
- `mage feature-store registry`: The registry, read with Feast's SDK: its views, services and digest.
- `mage feature-store signature`: What a model trained on the feature service depends on, now.
- `mage feature-store skew`: The service's values online against the offline store now; 1 when they differ.
- `mage feature-store training-set`: The service's features point in time, by when each row happened and was written.
- `mage release-promote`: Evaluate a version against the model's release policy and, if it passes, move the policy's alias to it.
- `mage release-rollback`: Give the model's alias back to the version that held it before the last promotion.
- `mage release-status`: Show a model's release policy, the version holding its alias and its release log; with --version, evaluate that version against the policy and the current champion.

## [Maintenance](maintenance.md)

Check the setup, see what runs, clean stored outputs and logs, and cloud clusters.

- `mage clean-cached-variables`: Remove stored block outputs: scheduled runs' partitions, and outputs of editor and mage run runs, older than the retention period or --older-than.
- `mage clean-old-logs`: Remove run logs older than the project's log retention period (retention_period under logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a retention period nothing is removed.
- `mage completions`: Print shell completion for mage: commands, subcommands and options. For bash: mage completions bash > ~/.local/share/bash-completion/completions/mage; zsh: mage completions zsh > "$\{fpath[1]\}/_mage"; fish: mage completions fish > ~/.config/fish/completions/mage.fish.
- `mage config`: Show the settings a project runs with and where each comes from: the folder for outputs and logs, the metadata database (password hidden), the Python the CLI uses.
- `mage create-spark-cluster`: Create EMR cluster for MageML project.
- `mage db copy`: Copy the project's metadata database (runs, triggers, users, roles, secrets) into an empty one, such as PostgreSQL when the project outgrows SQLite. Stop the server and the scheduler first: writes during the copy are not copied. Then set MAGE_DATABASE_CONNECTION_URL to the new database.
- `mage db repoint`: Re-point a project's triggers, secrets and jobs to where the project is now, after a restore or a move to another path. The metadata database keeps them under the path the project had, so at a new path the project sees none of them. A server re-points them at start when the old path no longer holds the project; this command is for the other cases its warning names. Stop the server first: the command refuses while a server holds the scheduler lease. A trigger made again at the new path since (same pipeline and name) is removed when it has no runs, and the old one, which has the run history, is kept; one with runs, or a secret set under both paths, stops the command with a list. Exits 0 when re-pointed, 1 when such a clash stopped it, 2 when a server runs or the project is missing.
- `mage doctor`: Check what MageML needs (the project, its database, disk space, Python and MageML, the CLI's version, uv, Rust, R, Docker, the server's port) and say how to fix each problem. Exits with 1 when something must be fixed. --fix corrects what is safe to correct.
- `mage help`: Show a command's reference: what it does, its usage, arguments and options, and examples with their output. Without a command, every command by group with its purpose.
- `mage status`: Show what runs now: whether the server answers, which host's scheduler holds the project (and its last heartbeat), runs running and waiting, the database and the engine.
- `mage upgrade-check`: Check for a newer MageML release than the one installed (the repository's latest release, as the server's header badge does). Exits 0 when up to date, 1 when a newer release is out, 3 when the release list cannot be reached: a script can act on it.
