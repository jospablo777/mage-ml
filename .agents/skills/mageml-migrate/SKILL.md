---
name: mageml-migrate
description: Migrates pipelines across MageML versions, library majors and languages, proving outputs unchanged. Use when upgrading MageML or a library, moving off Mage, or rewriting a block in another language.
---

# Migrate pipelines

Every migration follows one loop: record what the pipeline produces now, change one thing,
compare. A golden run is the record; `mage golden compare` is the comparison.

```bash
mage run <project> <pipeline> --var day=2026-01-31
mage golden record <project> <pipeline>        # before the change
# ... upgrade MageML, a library, or rewrite a block ...
mage run <project> <pipeline> --var day=2026-01-31
mage golden compare <project> <pipeline>       # exit 1 names the block whose output changed
```

## Use another skill when

| The task | Skill |
| --- | --- |
| Change table schemas, or move the metadata database | `mageml-migrate-database` |
| Turn a script, notebook or DAG into a pipeline | `mageml-convert-code` |
| What pandas 3 and Polars 2 changed | `mageml-pandas`, `mageml-polars` |
| DuckDB versions and file formats | `mageml-duckdb` |
| Back up before upgrading | `mageml-backup-and-restore` |
| Keep a library's old major for some blocks | `mageml-python-workers` |

## MageML versions

1. Read the upgrade notes of every release between yours and the target:
   [references/mageml-versions.md](references/mageml-versions.md).
2. Back up the metadata database and the data folder's secrets key (`mageml-run-server`).
3. Upgrade in the project's environment, pinned:
   `uv lock --upgrade-package mage-ml && uv sync` (or `uv add "mage-ml==<version>"`), with
   `mageml-engine` when the project uses services or integrations.
4. Start the server: it migrates the database, in one transaction, from any release since
   0.1.0. `mage doctor`, then the golden comparison per pipeline.
5. Update the agent skills: `mage agents install <project>`; `mage agents check` says
   when they are stale.

From Mage (the `mage-ai` package, 0.9.x): MageML is based on Mage 0.9.79, on Python 3.12,
pandas 3, Polars 2, NumPy 2 and SQLAlchemy 2. Install `mage-ml` in a new environment and
start it on a copy of the project and of its database first; follow the library steps
below for the blocks.

## Library majors

| Upgrade | What changes for blocks | How |
| --- | --- | --- |
| pandas 2 to 3 | Text is `str`, copy-on-write, `object` checks fail | [references/libraries.md](references/libraries.md); `mageml-pandas` |
| Polars 0.19 or 1 to 2 | Texts in `then()` name columns, `dtype is` is false (the table in `mageml-polars`); nanosecond datetimes outside 1677 to 2262 wrap; what Polars 1 deprecated may be gone | Run with `-W error::DeprecationWarning` on Polars 1 first; `mageml-polars` |
| DuckDB 1 to 2 | Relation methods and result fetching | `mageml-duckdb` (its `versions.md` maps every changed call) |
| A library only some blocks need at an old major | Keep those blocks on it | A Python worker with its own lock (`mageml-python-workers`) |

Upgrade a library for the blocks that need it first, in a worker, while the rest stays:
the worker's lock pins the old major, and frames cross as Arrow.

## Languages

| From, to | Why | Notes |
| --- | --- | --- |
| pandas to SQL | The data is in a database | Push filters and joins down (`mageml-sql-blocks`) |
| pandas to Polars | Speed and memory | Lazy scans; same results with explicit sorts (`mageml-polars`) |
| Python to Rust | A hot step, measured | Rust blocks are Polars; consecutive Rust blocks compile into one program (`mageml-rust-blocks`) |
| Python to R | A model or package only R has | R blocks get Arrow frames; three types change (`mageml-data-types`) |

Rewrite one block at a time, keep its name and output columns, and compare: the golden
check says whether the new block's output equals the old one's. Measure speed before and
after (`mageml-optimize-pipeline`); a rewrite that is not faster isn't worth keeping.

## Done when

| Claim | Evidence |
| --- | --- |
| The before was recorded | `mage golden record <project> <pipeline>` ran before the change, on a fixed day |
| The after is equal | `mage golden compare <project> <pipeline>` exits 0 after it, on the same day |
| Differences are explained | Each block the compare names has its cause found and was fixed, or accepted in writing |
| It was done in steps | One version or one language at a time, each compared |
| The way back exists | A backup and the old lock files allow returning to the previous state |

## Gotchas

- **Several changes at once can't be told apart**: upgrade MageML, then libraries, then
  languages, comparing after each.
- **Golden files must come from the same input**: record and compare on the same day's
  data, or a fixed sample.
- **Exporters write during these runs**: point them at a test target while migrating.
- **Two gains, in two steps.** Blocks from mage-ai with only the changes their libraries
  need already run faster on MageML; taking and returning a `LazyFrame` is the second step,
  and the larger one for memory. On five years of a sales table (10.7 million rows, Polars
  0.19 blocks): 79 s and 36 GB on mage-ai 0.9.75, 21 s and 21 GB on MageML with the same
  blocks, 7.5 s and 1.1 GB with LazyFrames.
- **`mage doctor <project> --fix`** removes the `variables_dir` lines mage-ai saved in each
  pipeline, paths of the old machine that MageML ignores.
- **Older databases**: a database from any MageML release since 0.1.0 migrates on start;
  keep the backup until the new version has run for a while.
- **No way back on the same database**: from 0.9.9, an older MageML stops on a database a
  newer one upgraded ("upgraded by a newer MageML"). To go back, restore the backup taken
  before the upgrade.
