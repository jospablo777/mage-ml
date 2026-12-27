# Environments

*The Python workers, R and Rust environments blocks run in, and the disk they use.*

The Python workers, R and Rust environments blocks run in, and the disk they use.

| Command | What it does |
| --- | --- |
| [`mage r add`](#mage-r-add) | Add R packages to an R environment, once its rproject.toml resolves, and install them. |
| [`mage r init`](#mage-r-init) | Create an R environment with rv and install its packages: the project's default in `<project>/r`, or a named one in `<project>/r_environments/<name>` with --environment. |
| [`mage r setup`](#mage-r-setup) | Check the tools R blocks need, R, rv and rig, and print how to install the missing ones. |
| [`mage r status`](#mage-r-status) | Check that R blocks can run: the R version, the library and the packages MageML needs. |
| [`mage r sync`](#mage-r-sync) | Install the packages of an R environment, as rv.lock pins them. |
| [`mage rust add`](#mage-rust-add) | Add crates to a Rust environment, once its Cargo.toml resolves (cargo metadata). |
| [`mage rust build`](#mage-rust-build) | Build every Rust block of the project, so runs start without compiling. Use it when deploying, or to compile the dependencies once. |
| [`mage rust init`](#mage-rust-init) | Create a Rust environment, the crates Rust blocks use: the project's default in `<project>/rust`, or a named one in `<project>/rust_environments/<name>` with --environment. |
| [`mage rust status`](#mage-rust-status) | Check that Rust blocks can build: cargo, rustc, the workspace and its crates. |
| [`mage storage clean`](#mage-storage-clean) | Removes what can go: what a running build, run or worker holds is left. |
| [`mage storage show`](#mage-storage-show) | How much room each area takes, and how much of it can go. |
| [`mage workers assign`](#mage-workers-assign) | Sets the Python worker of several blocks, or of a whole chain, at once. |
| [`mage workers list`](#mage-workers-list) | The project's Python workers and whether each is prepared for its lock. |
| [`mage workers new`](#mage-workers-new) | Adds a Python worker in `python_workers/<name>/` from a template, locked and prepared. |
| [`mage workers prepare`](#mage-workers-prepare) | Builds each worker's environment from its uv.lock (uv sync --locked). |

## mage r add

Add R packages to an R environment, once its rproject.toml resolves, and install them.

```text
mage r add [OPTIONS] PACKAGES...
```

| Argument or option | What it is |
| --- | --- |
| `PACKAGES` | R packages: CRAN names such as xgboost, or GitHub repositories such as tidyverse/dplyr@v1.1.4. (required) |
| `--project` | path of the MageML project; also the first argument. (default `.`) |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |
| `--snapshot` | CRAN as on this date (Posit Package Manager), such as 2026-10-12: rv pins versions by snapshot. |
| `--sync, --no-sync` | install them now (rv sync). (default `True`) |

## mage r init

Create an R environment with rv and install its packages: the project's default in `<project>/r`, or a named one in `<project>/r_environments/<name>` with --environment.

```text
mage r init [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--package, -p` | an R package to install; repeat for more. Defaults to the tidyverse. |
| `--r-version` | the R version of the environment. (default `4.6`) |
| `--install-r` | install the R version with rig (https://github.com/r-lib/rig) when it is missing. |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |

## mage r setup

Check the tools R blocks need, R, rv and rig, and print how to install the missing ones.

```text
mage r setup [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--r-version` | the R version of the environment. (default `4.6`) |

## mage r status

Check that R blocks can run: the R version, the library and the packages MageML needs.

```text
mage r status [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |

## mage r sync

Install the packages of an R environment, as rv.lock pins them.

```text
mage r sync [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |

## mage rust add

Add crates to a Rust environment, once its Cargo.toml resolves (cargo metadata).

```text
mage rust add [OPTIONS] CRATES...
```

| Argument or option | What it is |
| --- | --- |
| `CRATES` | crates: regex, regex@1.11 or polars@0.55\[lazy,sql]; without a version, the newest on crates.io. (required) |
| `--project` | path of the MageML project; also the first argument. (default `.`) |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |
| `--toolchain` | also set the Rust version blocks build with. |

## mage rust build

Build every Rust block of the project, so runs start without compiling. Use it when deploying, or to compile the dependencies once.

```text
mage rust build [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |

## mage rust init

Create a Rust environment, the crates Rust blocks use: the project's default in `<project>/rust`, or a named one in `<project>/rust_environments/<name>` with --environment.

```text
mage rust init [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |
| `--crate, -c` | a crate every Rust block can use: regex, regex@1.11 or polars@0.55\[lazy,sql]; without a version, the newest on crates.io. Repeat for more. |
| `--toolchain` | the Rust version blocks build with, such as 1.98.0. |

## mage rust status

Check that Rust blocks can build: cargo, rustc, the workspace and its crates.

```text
mage rust status [OPTIONS] [PROJECT_PATH]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. |
| `--environment, -e` | a named environment (`r_environments/<name>` or `rust_environments/<name>`); the project's default environment when left out. |

**Whether Rust blocks can build**

```bash
$ mage rust status demo
cargo: cargo 1.98.0 (797e8a9bc 2026-08-05)
rustc: rustc 1.98.0 (88d9e12ae 2026-08-18)
workspace: not created
target directory: /home/me/.cache/mage/rust/target
Rust blocks: 0
Rust blocks can build.
```

## mage storage clean

Removes what can go: what a running build, run or worker holds is left.

```text
mage storage clean [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | a MageML project, for its engine folders and block outputs too; also the first argument. The current folder when it is one. |
| `--older-than` | days without use after which an item can go. (default `14.0`) |
| `--all` | also the dependencies Rust blocks share (they build again). |
| `--area` | only these areas (repeat): rust_builds, environments, project_run, project_triggers, ..., block_outputs, run_records. |
| `--dry-run` | say what would go; remove nothing. |

## mage storage show

How much room each area takes, and how much of it can go.

```text
mage storage show [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | a MageML project, for its engine folders and block outputs too; also the first argument. The current folder when it is one. |
| `--older-than` | days without use after which an item can go. (default `14.0`) |
| `--all` | also the dependencies Rust blocks share (they build again). |
| `--json` | print JSON. |
| `--items` | list each area's items. |

**How much room each area takes, and how much can go**

```bash
$ mage storage show --project demo
Rust block builds                            25.8 GB  can go       0 B  ~/.cache/mage/rust/target
Rust block programs                           4.8 GB  can go       0 B  ~/.cache/mage/rust/bin
Block environments                            8.2 GB  can go    1.2 GB  ~/.cache/mage/environments
Runs on the engine (mage run, local runs)        0 B  can go       0 B  demo/.mage/run
Block outputs                                    0 B  can go       0 B  ~/.mage_data/demo

1.2 GB can go: mage storage clean --project demo
```

## mage workers assign

Sets the Python worker of several blocks, or of a whole chain, at once.

```text
mage workers assign [OPTIONS] WORKER PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `WORKER` | a worker, mage for MageML's Python, or pipeline for the pipeline's. (required) |
| `PIPELINE_UUID` | the pipeline. (required) |
| `--blocks` | the blocks, comma separated. |
| `--chain` | a block: every block of its chain, as compiling plans it. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage workers list

The project's Python workers and whether each is prepared for its lock.

```text
mage workers list [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

**The project's Python workers**

```bash
$ mage workers list -p demo
No Python workers: add one with mage workers new <name> --template feast, or a uv project in python_workers/<name>/.
```

## mage workers new

Adds a Python worker in `python_workers/<name>/` from a template, locked and prepared.

```text
mage workers new [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` | its name in YAML, such as feast. (required) |
| `--template` | what it starts with: empty, feast, mlflow, ml-inference or polars. (default `empty`) |
| `--label` | the name the editor shows, such as "Feast worker"; the template's by default. |
| `--prepare, --no-prepare` | lock and prepare it now. (default `True`) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage workers prepare

Builds each worker's environment from its uv.lock (uv sync --locked).

```text
mage workers prepare [OPTIONS] [NAMES]...
```

| Argument or option | What it is |
| --- | --- |
| `NAMES` | the workers; all of them by default. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
