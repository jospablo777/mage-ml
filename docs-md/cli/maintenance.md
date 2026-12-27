# Maintenance

*Check the setup, see what runs, clean stored outputs and logs, and cloud clusters.*

Check the setup, see what runs, clean stored outputs and logs, and cloud clusters.

### When something is off

```mermaid
flowchart TD
  off(["something is off"]) --> doctor["mage doctor"]
  doctor -->|"✖ a problem"| fix["apply the fix it names"]
  fix --> doctor
  doctor -->|"✔ all in place"| status["mage status"]
  status -->|"server off"| start["mage start"]
  status -->|"scheduler heartbeat old"| restart["restart the server;<br/>another takes over after 30 s"]
  status -->|"runs running"| runs["mage runs list --status running"]
  config["mage config"] -. "where each setting comes from" .-> doctor
```

### Where mage config finds each setting

```mermaid
flowchart LR
  subgraph outputs ["Outputs and logs folder"]
    direction LR
    p["MAGE_PROJECT_<br/>DATA_DIR"] -->|else| a["MAGE_DATA_DIR"] -->|else| b["metadata.yaml<br/>variables_dir"] -->|else| c["~/.mage_data"]
  end
  subgraph database ["Metadata database"]
    direction LR
    d["MAGE_DATABASE_<br/>CONNECTION_URL"] -->|else| e["DB_USER, DB_PASS,<br/>DB_HOST, DB_NAME"] -->|else| f["SQLite in the<br/>outputs folder"]
  end
```

| Command | What it does |
| --- | --- |
| [`mage clean-cached-variables`](#mage-clean-cached-variables) | Remove stored block outputs: scheduled runs' partitions, and outputs of editor and mage run runs, older than the retention period or --older-than. |
| [`mage clean-old-logs`](#mage-clean-old-logs) | Remove run logs older than the project's log retention period (retention_period under logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a retention period nothing is removed. |
| [`mage completions`](#mage-completions) | Print shell completion for mage: commands, subcommands and options. For bash: mage completions bash > ~/.local/share/bash-completion/completions/mage; zsh: mage completions zsh > "$\{fpath[1]\}/_mage"; fish: mage completions fish > ~/.config/fish/completions/mage.fish. |
| [`mage config`](#mage-config) | Show the settings a project runs with and where each comes from: the folder for outputs and logs, the metadata database (password hidden), the Python the CLI uses. |
| [`mage create-spark-cluster`](#mage-create-spark-cluster) | Create EMR cluster for MageML project. |
| [`mage db copy`](#mage-db-copy) | Copy the project's metadata database (runs, triggers, users, roles, secrets) into an empty one, such as PostgreSQL when the project outgrows SQLite. Stop the server and the scheduler first: writes during the copy are not copied. Then set MAGE_DATABASE_CONNECTION_URL to the new database. |
| [`mage db repoint`](#mage-db-repoint) | Re-point a project's triggers, secrets and jobs to where the project is now, after a restore or a move to another path. The metadata database keeps them under the path the project had, so at a new path the project sees none of them. A server re-points them at start when the old path no longer holds the project; this command is for the other cases its warning names. Stop the server first: the command refuses while a server holds the scheduler lease. A trigger made again at the new path since (same pipeline and name) is removed when it has no runs, and the old one, which has the run history, is kept; one with runs, or a secret set under both paths, stops the command with a list. Exits 0 when re-pointed, 1 when such a clash stopped it, 2 when a server runs or the project is missing. |
| [`mage doctor`](#mage-doctor) | Check what MageML needs (the project, its database, disk space, Python and MageML, the CLI's version, uv, Rust, R, Docker, the server's port) and say how to fix each problem. Exits with 1 when something must be fixed. --fix corrects what is safe to correct. |
| [`mage help`](#mage-help) | Show a command's reference: what it does, its usage, arguments and options, and examples with their output. Without a command, every command by group with its purpose. |
| [`mage status`](#mage-status) | Show what runs now: whether the server answers, which host's scheduler holds the project (and its last heartbeat), runs running and waiting, the database and the engine. |
| [`mage upgrade-check`](#mage-upgrade-check) | Check for a newer MageML release than the one installed (the repository's latest release, as the server's header badge does). Exits 0 when up to date, 1 when a newer release is out, 3 when the release list cannot be reached: a script can act on it. |

## mage clean-cached-variables

Remove stored block outputs: scheduled runs' partitions, and outputs of editor and mage run runs, older than the retention period or --older-than.

```text
mage clean-cached-variables [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to clean variables. (required) |
| `--pipeline-uuid` | uuid of the pipeline to clean. |
| `--older-than` | remove stored outputs older than this, such as 12h or 7d (0d removes all); the project's variables_retention_period by default. |
| `--dry-run, --no-dry-run` | list what would be removed, with sizes, and remove nothing. |

**Remove every stored output**

```bash
$ mage clean-cached-variables demo --older-than 0d
Removing stored outputs older than 0d.
Removing /home/me/projects/data/demo/pipelines/example_pipeline/.variables/fill_in_missing_values (0.0 MB)
Removing /home/me/projects/data/demo/pipelines/example_pipeline/.variables/load_titanic (0.1 MB)
Removing /home/me/projects/data/demo/pipelines/example_pipeline/.variables/3/20261208T030920_751247 (0.1 MB)
Removing /home/me/projects/data/demo/pipelines/example_pipeline/.variables/2/20261208T030920_751247 (0.1 MB)
Removed 4 folders, 0.2 MB.
```

## mage clean-old-logs

Remove run logs older than the project's log retention period (retention_period under logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a retention period nothing is removed.

```text
mage clean-old-logs [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to clean old logs. (required) |
| `--pipeline-uuid` | uuid of the pipeline to clean. |

## mage completions

Print shell completion for mage: commands, subcommands and options. For bash: mage completions bash > ~/.local/share/bash-completion/completions/mage; zsh: mage completions zsh > "$\{fpath[1]\}/_mage"; fish: mage completions fish > ~/.config/fish/completions/mage.fish.

```text
mage completions [OPTIONS] SHELL
```

| Argument or option | What it is |
| --- | --- |
| `SHELL` | bash, zsh or fish. (required) |

## mage config

Show the settings a project runs with and where each comes from: the folder for outputs and logs, the metadata database (password hidden), the Python the CLI uses.

```text
mage config [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `--json` | print JSON (documented keys). |

**The settings, and where each comes from**

```bash
$ mage config demo
project        /home/me/projects/demo  (argument)
variables_dir  /home/me/projects/data/demo  (MAGE_DATA_DIR)
database       sqlite:////home/me/projects/mage.db  (MAGE_DATABASE_CONNECTION_URL)
logs_dir       /home/me/projects/data/demo  (variables_dir)
python         /home/me/projects/.venv/bin/python3  (MAGE_CLI_PYTHON, set by mage)
```

## mage create-spark-cluster

Create EMR cluster for MageML project.

```text
mage create-spark-cluster [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project that contains the EMR config. (required) |

## mage db copy

Copy the project's metadata database (runs, triggers, users, roles, secrets) into an empty one, such as PostgreSQL when the project outgrows SQLite. Stop the server and the scheduler first: writes during the copy are not copied. Then set MAGE_DATABASE_CONNECTION_URL to the new database.

```text
mage db copy [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | the MageML project (the current folder by default). |
| `--to` | the database to copy into, as a SQLAlchemy URL (postgresql+psycopg2://user:pass@host/db); it must be empty. (required) |
| `--from` | the database to copy from; the project's by default. |

## mage db repoint

Re-point a project's triggers, secrets and jobs to where the project is now, after a restore or a move to another path. The metadata database keeps them under the path the project had, so at a new path the project sees none of them. A server re-points them at start when the old path no longer holds the project; this command is for the other cases its warning names. Stop the server first: the command refuses while a server holds the scheduler lease. A trigger made again at the new path since (same pipeline and name) is removed when it has no runs, and the old one, which has the run history, is kept; one with runs, or a secret set under both paths, stops the command with a list. Exits 0 when re-pointed, 1 when such a clash stopped it, 2 when a server runs or the project is missing.

```text
mage db repoint [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | the MageML project at its new path (the current folder by default). |
| `--from` | the path the triggers, secrets and jobs are kept under, as the server's warning names it. (required) |
| `--dry-run` | print what would move, change nothing. |
| `--json` | print JSON (triggers, secrets, jobs, duplicates_removed) instead of text. |

**A project restored at another path gets its triggers and secrets back**

```bash
$ mage db repoint demo --from /home/me/projects/demo
Re-pointed 1 trigger(s), 1 secret(s), 0 job(s) from /home/me/projects/demo to /srv/demo.
```

**See what would move first**

```bash
$ mage db repoint demo --from /home/me/projects/demo --dry-run
Would re-point 1 trigger(s), 1 secret(s), 0 job(s) from /home/me/projects/demo to /srv/demo.
```

## mage doctor

Check what MageML needs (the project, its database, disk space, Python and MageML, the CLI's version, uv, Rust, R, Docker, the server's port) and say how to fix each problem. Exits with 1 when something must be fixed. --fix corrects what is safe to correct.

```text
mage doctor [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `--json` | print JSON (documented keys). |
| `--fix` | remove the variables_dir lines pipelines keep from mage-ai, which MageML ignores. |

**Check the setup; each problem comes with its fix (exit 1 when one must be fixed)**

```bash
$ mage doctor demo
✔ Project    /home/me/projects/demo
✔ Database   sqlite:////home/me/projects/mage.db
✔ Disk       74.9 GB free where outputs go
✔ Python     /home/me/projects/.venv/bin/python3 3.12.11
✔ MageML     mage-ml 0.8.0 imports
✔ CLI        mage-cli 0.1.0
✔ uv         /home/me/.local/bin/uv
✔ Rust       /home/me/.cargo/bin/cargo
✔ R          /usr/local/bin/Rscript
✔ Docker     /usr/local/bin/docker
✔ Port 6789  free for mage start

Everything MageML needs is in place.
```

## mage help

Show a command's reference: what it does, its usage, arguments and options, and examples with their output. Without a command, every command by group with its purpose.

```text
mage help [OPTIONS] [COMMAND]...
```

| Argument or option | What it is |
| --- | --- |
| `COMMAND` | The command, such as run or workers list; none lists every command. |

**A command's reference in the terminal**

```bash
$ mage help workers list
mage workers list
The project's Python workers and whether each is prepared for its lock.
Usage: mage workers list [OPTIONS]
Options:
  --project, -p  path of the MageML project. (default .)
Example: The project's Python workers
  $ mage workers list -p demo
  No Python workers: add one with mage workers new <name> --template feast, or a uv project in python_workers/<name>/.
```

## mage status

Show what runs now: whether the server answers, which host's scheduler holds the project (and its last heartbeat), runs running and waiting, the database and the engine.

```text
mage status [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project (the current folder by default). |
| `--port` | the server's port. (default `6789`) |
| `--json` | print JSON (documented keys). |

**What runs now**

```bash
$ mage status demo
demo status  /home/me/projects/demo
  [off]     Server     nothing answers on port 6789 (mage start demo; --port for another)
  [off]     Scheduler  not running: no server schedules this project (mage start runs one)
  [off]     Runs       0 running, 0 waiting to start
  [ok]      Database   sqlite:////home/me/projects/mage.db (220.0 KB)
  [off]     Engine     not installed (streams and services in Rust: uv pip install "mage-ml[services]")
```

## mage upgrade-check

Check for a newer MageML release than the one installed (the repository's latest release, as the server's header badge does). Exits 0 when up to date, 1 when a newer release is out, 3 when the release list cannot be reached: a script can act on it.

```text
mage upgrade-check [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--json` | print JSON (documented keys). |

**Is a newer release out? (exit 1 when it is)**

```bash
$ mage upgrade-check
MageML 0.10.0 is out; this is 0.9.0.
  Upgrade: uv pip install --upgrade mage-ml
  What changed: https://github.com/jospablo777/mage-ml/releases/tag/v0.10.0
```
