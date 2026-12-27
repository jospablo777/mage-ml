---
name: mageml-python-workers
description: Runs chosen Python blocks in workers with their own packages and Python, such as pandas 2. Use when a library needs versions MageML can't have, a model loads only with its versions, or heavy libraries stay apart.
---

# Python workers

A worker is a uv project in `python_workers/<name>/` (`pyproject.toml` and `uv.lock`, both in
Git). A block that chooses it runs in a warm process of that environment; tables cross between
blocks as Arrow, whatever the pandas or Python on each side. Use one for a single block or a
few: for all blocks of a pipeline a pipeline environment is simpler
(`mageml-python-environments`).

## Use another skill when

| The task | Skill |
| --- | --- |
| Every block of a pipeline needs the packages | `mageml-python-environments` (a pipeline environment) |
| Why pandas 2 code breaks on pandas 3 | `mageml-pandas` |
| Feast, MLflow or model scoring in a worker | `mageml-feature-store`, `mageml-track-experiments`, `mageml-model-inference` |
| A value changes type crossing into a worker | `mageml-data-types` |
| Workers inside an exported service | `mageml-export-service` |

## Create, lock, prepare

```bash
mage workers new legacy --label "pandas 2" --no-prepare -p <project>   # or --template feast|mlflow|ml-inference|polars
```

```toml
# python_workers/legacy/pyproject.toml
[project]
name = "mageml-worker-legacy"          # never one of its packages' names
version = "0"
requires-python = ">=3.12"
dependencies = ["pandas>=2.2,<3", "pyarrow"]

[tool.mageml.worker]
label = "pandas 2"
memory = "4 GiB"                       # optional: a block over it fails instead of the server
```

```bash
uv lock --project <project>/python_workers/legacy
mage workers prepare legacy -p <project>      # builds the environment from uv.lock
mage workers list -p <project>                # each worker and whether it is prepared
```

A run never installs packages: a block whose worker isn't prepared fails saying how to
prepare it. Preparing imports the packages once, so the first run starts at once. The
**Workers** page does the same with a package picker, warns when uv would lock a years-old
release (**Held back**), and audits the lock for vulnerabilities (**Security**).

## Choose where a block runs

```bash
mage workers assign legacy <pipeline> --blocks legacy_scoring -p <project>
mage workers assign legacy <pipeline> --chain legacy_scoring -p <project>   # its whole chain
```

```yaml
# pipelines/<pipeline>/metadata.yaml
environment:
  worker: features             # default for the pipeline's Python blocks
blocks:
- uuid: legacy_scoring
  configuration:
    python_worker: legacy      # this block; `mage` is MageML's own Python
```

In the editor, the block header's **Runs in** chip, or the pipeline's **Settings**, **Where
Python blocks run**.

## What crosses between workers

Checked here: a loader on MageML's pandas 3 returned text, a nullable integer and a UTC
timestamp; the block in a pandas 2 worker got them as `object`, `Int64` and
`datetime64[us, UTC]`; the exporter back on pandas 3 got `str`, `Int64` and UTC, the missing
value still missing.

- Tables arrive as what the worker has: a Polars table reaches a worker without Polars as
  pandas, and the other way round. A worker with pandas needs pyarrow.
- Other Python objects (a fitted model, a set) cross as pickle, which only Python with the
  same packages reads: return tables or JSON values between workers.
- Run variables arrive as JSON values; others are left out.

## Cost

Copying inputs and outputs as Arrow files is the cost of a worker (a million rows of four
columns across three workers: 4 seconds). Keep consecutive blocks that need the same packages
in one worker, and blocks MageML's Python can run in MageML's Python. Warm processes start a
block in about 5 ms; at most four stay idle per worker (`MAGE_WARM_WORKER_MAX_IDLE`) and stop
after 5 minutes. Workers whose locks resolve to the same versions run as one process in
pipeline runs.

## Done when

| Claim | Evidence |
| --- | --- |
| The worker is built | `mage workers list -p <project>` shows it prepared |
| The block runs in it | `mage run <project> <pipeline> --block-uuid <block>` passes, and the block can import the worker's packages |
| Tables cross exactly | A `@test` in the block after the worker checks row count, types and one exact value |
| The lock is in Git | `python_workers/<name>/pyproject.toml` and `uv.lock` are committed |
| The connector works there | A block that uses `mage_ai.io` in the worker has the connector's extra in the worker's `pyproject.toml` |

## Gotchas

- **A `mage_ai.io` connector fails in a worker**: the worker has only its own packages; add
  the connector's (the error names them).
- **A block fails with a missing package that MageML has**: the worker doesn't see MageML's
  packages. Add it to the worker's `pyproject.toml`, lock and prepare.
- **A run that doesn't start** names a worker to prepare: every block's worker is checked
  before the first block.
- **Dynamic and replicated blocks** run in MageML's Python; compiling refuses them in a
  worker.
- **A lock that resolves is not proof of a working set**: an old release may allow versions
  it never ran with. Watch **Held back** packages and run the blocks.
- **Module state stays in a warm process** (`mlflow.set_tracking_uri`): set it in each
  block that relies on it.
- **A worker doesn't get MageML's own credentials** (metadata database URL, session keys);
  blocks' secrets (`MAGE_SECRET_*`, project variables) are there.
- **Exported services** build each worker as a virtual environment from its lock, on its
  own Python if needed.
