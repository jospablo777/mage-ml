# Disk use

*What MageML keeps on a machine (Rust block builds, block environments, run folders, block outputs), how much room each takes, and removing what can go.*

MageML keeps files outside your project as you work: Rust blocks compile into a build folder
the projects on the machine share, Python workers get environments, and runs on the engine
keep their folders. `mage storage` shows how much room each takes and what of it can go; the
Settings page shows the same under **Server health > Disk use**.

```bash
mage storage show --project my_project
```

```text
Rust block builds      70.4 GB  can go   12.6 GB  ~/.cache/mage/rust/target
Rust block programs     4.8 GB  can go      0 B   ~/.cache/mage/rust/bin
Block environments     15.2 GB  can go    8.2 GB  ~/.cache/mage/environments
Runs on the engine     310.0 MB can go  290.4 MB  my_project/.mage/run
...
```

## What can go

| Area | Where | Can go |
| --- | --- | --- |
| Rust block builds | `MAGE_RUST_TARGET_DIR`, or `~/.cache/mage/rust/target` | A block's build files (its program, compiled crate and fingerprints) not built for `--older-than` days (14 by default); incremental build data. The dependencies blocks share only with `--all`: every block then builds them again. A block whose files went is built again when it runs. |
| Rust block programs | `rust/bin` beside the build folder | Nothing here: MageML keeps it within `MAGE_RUST_BINARY_CACHE_MB` (5,000 by default) itself. |
| Block environments | `MAGE_ENVIRONMENTS_DIR`, or `~/.cache/mage/environments` | An environment whose worker definition folder is gone (a deleted project or worker); one left half made for a day. The others are in use. |
| Runs on the engine, triggered and editor streams, development runs, builds, deploys | the project's `.mage/run`, `triggers`, `dev`, `dev-exec`, `build`, `deploy` | Each run's or build's folder untouched for `--older-than` days. |
| Block outputs | the project's variables folder (local or object storage) | As `mage clean-cached-variables --older-than` removes them. |

Nothing in use goes: a profile of the build folder Cargo is building (its lock), a trigger
slot a run holds, an environment being prepared, the outputs of a run that has not ended (a
triggered run's partition; a `mage run` holds its pipeline's outputs). A program a block is
running keeps working when its file goes. Before 0.9.3, block outputs went with
`--older-than 0` while a run was reading them, and a block that read them got no rows. A
block retried after the outputs of its run went fails and names the upstream block to run
again (local outputs of runs with a [run record](../pipelines/run-records.md)). A
`mage run` whose outputs are in object storage takes no lock: clean those when no such run
is going.

## Remove outputs after each run

Every block's output stays in the project's data folder (`~/.mage_data/<project>` by default)
until something removes it, so you can open it, compare it or rerun one block. For a pipeline
over tens of millions of rows that is gigabytes per run. `mage run` says so when a run leaves
1 GB or more:

```text
The outputs of this run take 4.5 GB in ~/.mage_data/my_project/pipelines/daily_load. To remove
them when a run succeeds, use --clean-after-success, or set clean_after_success: true in the
pipeline's metadata.yaml.
```

```yaml
# pipelines/daily_load/metadata.yaml
clean_after_success: true
```

The outputs then go when every block completes, in `mage run` and in triggered runs of batch
pipelines. A run that fails keeps them. The same switch is in the pipeline's settings page
(**Remove the outputs of runs that succeed**), and `mage run --no-clean-after-success` keeps
those of one run.

Leave it off for a pipeline whose outputs something reads later: a pipeline that starts after it
and loads them, a report or a data app, a dataset, a global data product, or a block you rerun
alone with `--block-uuid`. What its blocks wrote to tables and files of yours is not touched.

## A cap on the Rust build folder

After a block build, at most every six hours and without making the build wait, MageML
looks at the build folder's size. Past `MAGE_RUST_TARGET_MAX_GB` (30 by default; 0 for no
cap) it removes incremental data, then the builds of the blocks least recently built, never
one built within a week. The dependencies blocks share stay; when they alone are over the
cap nothing is removed, and `mage storage clean --all` or a higher cap is the way out.

## Remove it

```bash
mage storage clean --project my_project --dry-run    # what would go
mage storage clean --project my_project              # remove it
mage storage clean --area rust_builds --older-than 3
mage storage clean --area rust_builds --all          # also the shared dependencies
```

| Option | Default | |
| --- | --- | --- |
| `--project`, `-p` | none | Adds the project's engine folders and block outputs. |
| `--older-than` | 14 | Days without use after which an item can go. |
| `--all` | off | Also the dependencies Rust blocks share. |
| `--area` | all | Only these areas (repeat): `rust_builds`, `environments`, `project_run`, `project_triggers`, `project_dev`, `project_dev_exec`, `project_build`, `project_deploy`, `block_outputs`. |
| `--dry-run` | off | Say what would go; remove nothing. |
| `--json`, `--items` (show) | off | JSON, or each area's items with why each can go or stays. |

The API is `GET /api/storages/default?older_than=14&all=false` and `PUT` with
`{"storage": {"action": "clean", "older_than": 14}}`; both need the admin role, as the
caches are the machine's.

Tutorial: [Free the room old builds take](free-disk-space.md).
