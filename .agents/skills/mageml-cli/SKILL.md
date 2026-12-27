---
name: mageml-cli
description: Finds the mage command for a task and reads project state as text or JSON. Use when unsure which command to run, reading runs, logs or triggers, or scripting MageML in a shell or CI.
---

# Use the mage command

`mage` has about 120 commands. Don't guess their names or options: the CLI documents itself.

## Use another skill when

| The task | Skill |
| --- | --- |
| What the objects are | `mageml-concepts` |
| Build and run a pipeline | `mageml-build-pipeline` |
| A run failed | `mageml-debug-run` |
| What is broken across the project | `mageml-triage-project` |
| Gate a pull request on exit codes | `mageml-ci-cd` |
| Do it in the UI instead | `mageml-guide-ui` |

## Find the command

```bash
mage help                    # every command, grouped by what it is for
mage help triggers           # the commands of a group
mage help runs list          # one command: usage, arguments, options and examples
```

`mage <command> --help` shows the same. A mistyped command says what it meant ("Did you
mean: show?") and links its help. Read the command's examples before running it: they show
real output.

Most commands take the project folder as their first argument (`mage runs list shop`).
Check the usage line; a few take it as an option (`--project`).

## Read a project's state

| Question | Command |
| --- | --- |
| Which pipelines, with their last run | `mage pipelines list <project>` |
| A pipeline's blocks, variables and triggers | `mage pipelines show <project> <pipeline>` |
| Is the wiring right, does the code parse | `mage pipelines validate <project> <pipeline>`; every pipeline without `<pipeline>` |
| Recent runs, by status | `mage runs list <project>` |
| One run's blocks and durations | `mage runs show <project> <run_id>` |
| A run's log, every line | `mage logs <project> <run_id>` |
| Where a run's time went | `mage run-timeline <project> <run_id>` |
| How a pipeline did over 30 days | `mage health <project> <pipeline>` |
| Triggers and their next run | `mage triggers list <project>` |
| What runs now; the scheduler and server | `mage status <project>` |
| Where outputs, logs and the database are | `mage config <project>` |
| Whether the setup works, with fixes | `mage doctor <project>` |

These read commands answer in milliseconds, without starting MageML's Python.

Every command that works on a project takes it as its first argument, with `--project`, or
from the current folder when that is a project (it has a `metadata.yaml`):
`mage run shop sales`, `mage run --project shop sales`, and `mage run sales` inside `shop`.

## Script it

- **`--json`** gives machine-readable output with documented keys. Commands with it include
  `pipelines list`, `pipelines show`, `runs list`, `runs show`, `logs`, `triggers list`,
  `status`, `doctor`, `config`, `health`, `preview`, `run-diff` and `run-timeline`.
  Parse it with `jq` or your language; don't parse the tables.
- **Exit codes**: 0 is success. A failed run, a failed check or a problem found exits with 1
  (`mage run`, `mage pipelines validate`, `mage doctor`, `mage runs wait`,
  `mage golden compare`, `mage contract-check`, `mage agents check`); a bad argument with 2.
  Gate CI steps and scripts on them.
- **Wait for a run** that a trigger started. `mage triggers run` takes the trigger's id or
  name and prints the run's id; `mage runs wait` follows it and exits with 0 when it
  completed, 1 when it failed:

  ```bash
  mage triggers run <project> <trigger>
  mage runs wait <project> <run_id> --timeout 3600
  ```

- **Colors** are off when output is piped, or with `NO_COLOR=1`.

## Run things

| Task | Command | Skill |
| --- | --- | --- |
| Run a pipeline, with its tests | `mage run <project> <pipeline>` | `mageml-build-pipeline` |
| Start the server and UI | `mage start <project>` | `mageml-setup-project` |
| Store a secret | `mage secrets set <project> <name>` | `mageml-connect-data` |
| Schedule and backfill | `mage triggers create`, `mage backfills create` | `mageml-triggers`, `mageml-backfills-and-partitions` |
| Watch everything in the terminal | `mage tui <project>` | |

## Done when

| Claim | Evidence |
| --- | --- |
| The command exists as you wrote it | `mage help <command>` showed its usage and options before you ran it |
| It ran against the project you meant | `mage config <project>` names the data folder and database |
| It is the project's MageML | `uv run mage --version` is the version the project pins |
| A script reads it safely | The script uses `--json` and the exit code, not the table's text |
| The result was checked | A read command afterwards shows the change (`mage triggers list`, `mage runs show`) |

## Gotchas

- **Ctrl+C stops `mage run`**: the block that runs is stopped with the programs it started,
  no other block starts, and the exit code is 130. A second Ctrl+C ends it at once.
- **`mage doctor <project> --fix`** removes what is safe to remove: the `variables_dir` line
  pipelines from mage-ai carry, a path of another machine that MageML ignores.
- **`mage` runs the MageML of its environment.** In a uv project, run `uv run mage ...` so it
  is the project's version; another `mage` on PATH may be another version with other
  commands.
- **`mage run` is not a triggered run.** It runs in your process, without the scheduler:
  `execution_date` is the time it starts (UTC), not a schedule's date, and sensors wait for
  real (`--skip-sensors` skips them). To test a trigger, start the server and use
  `mage triggers run`.
- **Commands that schedule need the server running** (`mage start`): `triggers run` and
  `backfills run` create runs that the server's scheduler executes.
- `MAGE_CLI=python` forces the Python CLI, for comparing behavior or when the Rust front end
  is missing.
