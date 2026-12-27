---
name: mageml-setup-project
description: Installs MageML with uv, creates a project and starts the server. Use when setting MageML up, creating a project, installing an extra such as postgres, or upgrading to a new release.
---

# Set up MageML and a project

## Use another skill when

| The task | Skill |
| --- | --- |
| A fresh machine: uv, R, Rust and Docker in order | `mageml-setup-machine` |
| The server for a team: database, sign-in, proxies, upgrades | `mageml-run-server` |
| Linux services or macOS specifics | `mageml-run-on-linux`, `mageml-run-on-macos` |
| What each file and folder of the project is | `mageml-project-layout` |
| Something doesn't start or `mage doctor` reports a problem | `mageml-troubleshoot` |
| Try MageML on sample data first | `mageml-examples` |
| Put the project in Git | `mageml-version-control` |

## Install

MageML is the `mage-ml` package (not `mage-ai`, which is upstream Mage). It runs on Python
3.12 to 3.14, on Linux (x86_64, arm64) and macOS on Apple silicon; on Windows, inside WSL 2.
Install it in a uv project, so every version is locked:

```bash
uv init --python 3.12 my-pipelines
cd my-pipelines
uv add mage-ml
```

Run every command through the project's environment: `uv run mage ...`.

Extras add what blocks and pipelines need, in brackets:

| Need | Add |
| --- | --- |
| A database or cloud connector in blocks | its extra: `uv add "mage-ml[postgres,duckdb]"` |
| Data integration pipelines (sources to destinations) | `mage-ml[integrations]` |
| Exported services, stream services, faster scheduled runs | `mage-ml[services]` (the Rust engine) |
| Packages your Python blocks import | `uv add scikit-learn` (see `mageml-python-environments`) |

Rust and R are needed only for Rust or R blocks: `mageml-rust-environment`,
`mageml-r-environment`.

## Create the project and start the server

```bash
uv run mage init shop
uv run mage start shop
```

`mage init` creates the project folder with its block folders, `metadata.yaml`,
`io_config.yaml` and an example pipeline (`mageml-project-layout` explains each file).
In a folder with files, such as a repository you cloned, run `mage init .`: it adds what a
project needs, leaves your files as they are and prints the lines your `.gitignore` lacks.
`mage start` serves the UI at http://localhost:6789 (the next free port if that one is taken)
and runs the scheduler. Set `DISABLE_AUTO_BROWSER_OPEN=1` when starting it from a script, so
it does not open a browser. Check the setup, with fixes for what is wrong:

```bash
uv run mage doctor shop
uv run mage config shop
```

## First sign-in and who can reach the server

- Sign-in is on. The first user is `admin@admin.com` with password `admin`, in a container
  too; change it (or set `DEFAULT_OWNER_EMAIL` and `DEFAULT_OWNER_PASSWORD` before the first
  start). The server logs a warning at every start until it is changed, an error on a server
  others can reach.
- `mage start` answers on this machine only. To reach it from other machines, change the
  password first, then start it with `--host 0.0.0.0` (or `MAGE_LISTEN_ADDRESS=0.0.0.0`). In
  a container it answers every interface and the published ports decide.
- A web page served from another address that calls the server needs that address in
  `MAGE_ALLOWED_ORIGINS`.

Securing a server for a team: `mageml-secure-project`.

## Where MageML keeps its state

| What | Default | Change it with |
| --- | --- | --- |
| Block outputs and run logs | `~/.mage_data/<project>/` | `MAGE_DATA_DIR`, or `variables_dir` in the project's `metadata.yaml` |
| Two projects with one folder name | the second gets `<project>-<digest>/` | `MAGE_PROJECT_DATA_DIR`, the exact folder, to share one between copies |
| Metadata database (runs, triggers, users, secrets) | SQLite in that folder, `mage-ai.db` | `MAGE_DATABASE_CONNECTION_URL` |
| Secrets' encryption key | that folder | (keep it with the database) |

SQLite suits one machine. For a team, several servers or production, use PostgreSQL:

```bash
export MAGE_DATABASE_CONNECTION_URL="postgresql+psycopg2://mage:<password>@db:5432/mage"
```

The server creates and migrates the tables at start. Options, TLS and schemas:
`mageml-connect-data`.

## Done when

| Claim | Evidence |
| --- | --- |
| MageML is installed in the project's environment | `uv run mage --version` prints the version |
| The project is sound | `uv run mage doctor <project>` reports no problem |
| The server answers | `uv run mage status <project>` shows the server and its scheduler alive |
| You know where the state is | `uv run mage config <project>` prints the data folder and the database |
| The default password is gone | Signing in as `admin@admin.com` with `admin` fails |
| A pipeline runs | `uv run mage run <project> example_pipeline` exits 0 (a new project has it) |

## Upgrade

```bash
uv lock --upgrade-package mage-ml
uv sync
uv run mage agents install shop
```

Read the release notes of every minor version you cross (their upgrade notes list what
changes). The next `mage start` migrates the metadata database in one transaction; back up a
SQLite database first by copying it with the server stopped. The last command updates these
skills to the new version.

## Gotchas

- **The project folder and the data folder are separate.** Copying or committing the
  project does not take its runs, outputs or secrets; they are in the data folder.
- **Secrets are encrypted with a key in the data folder.** A new data folder (another
  machine, a new container volume) can't read secrets stored with the old one: set them
  again with `mage secrets set`.
- **SQLite on a network drive** (NFS, SMB, a cloud-mounted bucket) is unsafe for the
  metadata database. Use a local disk or PostgreSQL.
- **One project per `mage start`.** Start one server per project, each on its own port.
