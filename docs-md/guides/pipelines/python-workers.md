# Python workers

*Run each Python block with the packages and the Python it needs, next to blocks that need others.*

## Overview

A Python worker is a Python environment of its own that a block runs in. In one pipeline,
a block can read features with Feast, which needs pandas 2, a block can score with a model
saved by an older scikit-learn on Python 3.13, and the blocks around them run in
MageML's Python with pandas 3. Tables pass from block to block as Arrow, whatever the
pandas or Python on each side.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/diagrams/python-workers.dark.svg">
  <img src="../../../docs/images/diagrams/python-workers.light.svg" alt="Four blocks: Load orders in MageML's Python, Online features in the Feast worker, Score in the Scoring worker on Python 3.13, Save scores in MageML's Python; tables cross as Arrow, and each worker is a folder with pyproject.toml and uv.lock, prepared once" />
</picture>

A worker is a [uv](https://docs.astral.sh/uv/) project in `python_workers/<name>/`: a
`pyproject.toml` with its packages and a `uv.lock` with their exact versions, both in Git.
MageML prepares it once per lock and keeps the environment on the server, so runs start
without installing anything.

## When to use one

| Use a worker for | Example |
| --- | --- |
| A library that needs other versions than MageML's | Feast with pandas 2, a vendor client pinned to an old `requests` |
| A model that loads only with the versions it was saved with | an MLflow 2.8 model, a pickle from scikit-learn 1.3 |
| Heavy libraries kept out of MageML's Python | PyTorch, TensorFlow, CatBoost, XGBoost |
| Another Python | a library without wheels for MageML's Python yet |

A block that MageML's Python can run should stay there: it needs no process of its own
and no copy of its inputs (see [Performance](#performance)). To give one pipeline other
packages for all its blocks, a [pipeline environment](pipeline-environments.md)
is simpler.

## Tutorial

### 1. Open Workers

**Workers** is in the left navigation of every page. It lists each worker with its
Python, its packages, its size on the server, the blocks that use it, whether it can run
them, and its known vulnerabilities. A count beside **Workers** in the navigation says
how many workers need attention.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/workers-list.dark.png">
  <img src="../../../docs/images/screenshots/workers-list.light.png" alt="The Workers page: two workers, Feature store and Scoring, with their Python, packages, size, use, state and security" />
</picture>

### 2. Add a worker

**New worker** starts from a template (Feast, MLflow, ML inference, Polars or empty), or
from a `pyproject.toml` you paste: its packages, `requires-python` and `[tool.uv]` settings
are kept, the project name becomes the worker's, and pyarrow is added with pandas. It asks
for:

- **Name**: the worker's folder, `python_workers/<name>/`, and the name blocks select it by.
- **Display name**: how the editor shows it, such as "Feature store".
- **Python**: MageML's by default; uv installs another one when the worker needs it.
- **Packages**: type them in **Add packages**, several at once, as you would in
  `pyproject.toml`: `mlflow==2.8.1 pandas scikit-learn>=1.5`. Each package gets a version
  picker with its releases from the package index: **Newest that fits** (the default: the
  newest release that fits the other packages, chosen when it is locked), a release, or a
  range such as `>=3.15,<4`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/workers-new.dark.png">
  <img src="../../../docs/images/screenshots/workers-new.light.png" alt="New worker: templates, name, display name, Python, and the packages with a version each" />
</picture>

**Create and prepare** locks the packages with uv first. When they do not fit together,
nothing is written and the page says why, with uv's output one click away. Then the
worker prepares, with uv's lines on its page.

Names people often type for a package are translated: `sklearn` is installed as
`scikit-learn`, `pytorch` as `torch`, `cv2` as `opencv-python`.

### 3. Change its packages

A worker's **Packages** tab lists the packages it lists, each with its version, and
everything its lock installs, largest first. **Save and prepare** locks the change in a
copy of the worker; only a change uv locks reaches the worker, and the page shows the
packages that moved. **Check for updates** shows what updating would change before
anything does.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/workers-packages.dark.png">
  <img src="../../../docs/images/screenshots/workers-packages.light.png" alt="A worker's packages: the ones it lists with a version each, and everything it installs with its size" />
</picture>

The **pyproject.toml** tab shows the file itself, for what the package list does not:
extras, environment markers, a `[tool.uv]` index or source. Saving it is locked in a copy
first like any change; a file that is not TOML, or that names the project like one of its
packages, is refused with the reason. **Show uv.lock** shows the lock uv wrote, read only.

#### Packages held back

A package without a version gets the newest release **that fits the other packages**, and
uv finds one by going back through older releases. An old release often lists ranges
written before today's versions existed, so it can lock and still break. For example, with
`pandas==3.1.1` and `feast`, the newest Feast (0.68.0) needs `pandas<3`, so uv locks Feast
0.20.0 from 2022, whose `pandas>=1.0.0` allows pandas 3.

Before a new worker or a change is written, the page asks when uv would lock such an old
release, and nothing changes until you say:

```text
uv would install feast 0.20.0, not the newest 0.68.0
uv would lock feast 0.20.0 from April 2022, 4 years old; the newest is 0.68.0 (November
2026). feast 0.68.0 needs pandas>=1.4.3,<3, and the worker lists pandas==3.1.1.
[Change the versions]  [Go on with feast 0.20.0]
```

Versions you chose that cannot go together are refused the same way, in one sentence:
`feast 0.68.0 needs pandas>=1.4.3,<3, and the worker lists pandas==3.1.1`, or `There is no
release six==99.0 on the package index`, with uv's full output one click away.

After that, the page checks each listed package whose lock is below its newest release by
locking a copy with the newest one required. When that does not lock, the package shows
**Held back** with what the newest release needs and the line that rules it out:

```text
Held back at 0.20.0 (April 2022), 68 releases behind 0.68.0
feast 0.68.0 needs pandas>=1.4.3,<3, and the worker lists pandas==3.1.1.
```

The worker gets a **held back** badge, and Workers in the left navigation counts it.
Change the line that rules the newest release out (here `pandas<3`), or choose **Keep
0.20.0** to pin the old release on purpose. When the newest release does lock, the package
is only behind, and **Check for updates** moves it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/workers-pyproject.dark.png">
  <img src="../../../docs/images/screenshots/workers-pyproject.light.png" alt="A worker's pyproject.toml in the editor, with Save and prepare" />
</picture>

### 4. Choose where a block runs

Every Python block shows where it runs in its header. Click it to choose MageML's
Python, the pipeline's default, or a worker; the choice is saved at once. The dialog that
adds a block asks too.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/block-runs-in.dark.png">
  <img src="../../../docs/images/screenshots/block-runs-in.light.png" alt="A block's Runs in menu: MageML's Python, Feature store, Scoring, and Manage workers" />
</picture>

A pipeline's **Settings**, under **Where Python blocks run**, sets the default for its
Python blocks and lists every one with where it runs and whether that worker is ready.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/pipeline-workers.dark.png">
  <img src="../../../docs/images/screenshots/pipeline-workers.light.png" alt="A pipeline's settings: the default worker and a table of its Python blocks with where each runs" />
</picture>

### 5. Keep it secure

The **Security** tab checks the worker's lock against the OSV vulnerability database with
`uv audit`, each advisory with its link and the release that fixes it. **Fix
vulnerabilities** previews the update to the release that fixes every advisory of each
package; a package another one holds back is listed with uv's reason. Checks run in the
background and are kept for 12 hours per lock.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/workers-security.dark.png">
  <img src="../../../docs/images/screenshots/workers-security.light.png" alt="A worker's security: requests 2.31.0 with three advisories, fixed in 2.33.0, and Fix vulnerabilities" />
</picture>

## MageML's own Python, the default worker

A block that chooses no worker runs in MageML's own Python: the environment MageML is
installed in, such as the uv project where you ran `uv add mage-ml`. The Workers page shows
it first, as **MageML (default)**, with its Python, its main packages and how it was
installed, but does not change it. It is the environment the server runs in: a change
while MageML runs can leave it with half of a package's files, and a version MageML cannot
start with (pandas, pyarrow, SQLAlchemy) leaves no page to undo it.

Change it with uv in a terminal, then restart MageML:

| MageML installed | Add a package |
| --- | --- |
| In a uv project (`uv add mage-ml`) | `uv add scikit-learn` in that project's folder |
| As a uv tool | `uv tool install mage-ml --with scikit-learn --reinstall` |
| From the Docker image | `RUN uv pip install --python /opt/mage/bin/python scikit-learn` in your own image built from it |
| In another environment | `uv pip install --python <its python> scikit-learn` |

Its page in the app shows the command for the way this server's MageML is installed. For
packages only some blocks need, or versions that clash with MageML's (Feast with pandas 2,
an older MLflow), add a worker instead: MageML's own packages then never change.

## R and Rust environments

R and Rust blocks run in their language's **default environment**, the rv project in `r/` or
the Cargo workspace in `rust/`, unless the block or its pipeline chooses a **named** one.

| Use a named environment for | Example |
| --- | --- |
| R packages at other versions than the other blocks' | a model saved with an older tidymodels |
| Another R version | a package not yet built for R 4.6 |
| A heavy crate kept out of the other Rust blocks' builds | ONNX Runtime, a database driver with a C library |
| A crate at another version | a block that needs an older `arrow` |

Every Rust block depends on every crate its workspace lists, so a heavy crate in `rust/`
makes every Rust block build and link it. A named Rust environment builds into the same
target directory as the default, so crates compiled once serve both.

### Create one

On **Workers**, **New environment** asks for:

| Field | R (rv) | Rust (Cargo) |
| --- | --- | --- |
| Start from | The default environment's packages (with their locked versions), only what blocks need, or an `rproject.toml` you paste | The default's crates, only what blocks need, or a `Cargo.toml` you paste |
| Version | R version, such as `4.5` | Rust toolchain, such as `1.98.0` or `stable` (`rust-toolchain.toml`) |
| Pin versions | CRAN snapshot date, such as `2026-10-12`: the packages as CRAN had them that day (Posit Package Manager) | Each crate's version |
| Packages to add | `xgboost`, `tidyverse/dplyr@v1.1.4` (GitHub, at a tag) | `regex` (the newest on crates.io), `ndarray@0.16`, `polars@0.55[lazy,sql]` |

A pasted file keeps what it lists; what MageML's blocks need is added when it is missing (the
packages R blocks exchange data with; the `mage-block` crate and the block members). A
package or crate that is not one leaves no environment behind. Creating writes the files
only:

- R: `r_environments/<name>/rproject.toml` (and `rv.lock` when copied). **Sync the
  packages** on its page installs them; another R version is installed with
  [rig](../blocks/r-setup.md#several-r-versions).
- Rust: `rust_environments/<name>/` with `Cargo.toml`, `Cargo.lock` and
  `rust-toolchain.toml`. Its crates compile at the first build of a block in it.

From a terminal, which also installs the R packages:

```bash
mage r init path/to/project --environment models --r-version 4.5
mage r add xgboost tidyverse/dplyr@v1.1.4 --project path/to/project -e models --snapshot 2026-10-12
mage rust init path/to/project --environment onnx --crate ort@2 --toolchain 1.98.0
mage rust add ndarray@0.16 "polars@0.55[lazy,sql]" --project path/to/project -e onnx
mage r sync path/to/project --environment models
mage r status path/to/project --environment models
mage rust status path/to/project --environment onnx
```

Commit the files except the generated `.mage/` folder and the R library (`rv/library/`).

### Choose one

The chip in an R or Rust block's header says where it runs; click it to choose another. In
`metadata.yaml`, a block's choice comes first, then its pipeline's, then the default:

```yaml
environment:
  r: models          # every R block of the pipeline
  rust: onnx         # every Rust block of the pipeline
blocks:
- uuid: fit_model
  configuration:
    r_environment: models
- uuid: plot
  configuration:
    r_environment: default   # back to the project's own
```

A name the project does not have fails the block with the names it has. Blocks of one
environment that follow each other still run as one R session or one Rust program; a block
in another environment starts its own, and the Compile panel says where.

### Each environment's page

- the tools and their versions (Rscript, rv and rig; cargo and rustc);
- what stops its blocks and how to fix it, such as an R library that is not synced with
  `rv.lock`, with a **Sync the packages** button;
- the packages or crates, each with its locked version, and **Add packages** (or **Add
  crates**) with the snapshot date or toolchain to set: they are added to the file once it
  resolves with them, keeping its comments;
- `rproject.toml` or `Cargo.toml` to edit. **Check and save** resolves it with rv or cargo
  in a copy first: a package or crate that does not exist, or a version that cannot fit, is
  refused with the tool's reason and the file stays as it was;
- **Used by**: the pipelines and blocks that choose it;
- **Remove environment** for a named one, refused while blocks use it.

A project without a default Rust environment gets one from **Set up the Rust environment**.
The default R environment is created with `mage r init` in a terminal, since it installs
the tidyverse and takes minutes.

### In exported services

A [service](../../production/pipeline-services.md) installs each R environment its blocks use as its
`rv.lock` pins it, and builds one Rust binary per Rust environment. Service images have R
4.6: a named R environment on another R version is refused when exporting, with the reason.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/diagrams/worker-lifecycle.dark.svg">
  <img src="../../../docs/images/diagrams/worker-lifecycle.light.svg" alt="The package index and pyproject.toml are locked into uv.lock, which uv syncs into a prepared environment that block runs and exported services use" />
</picture>

- **Files.** `python_workers/<name>/pyproject.toml`, `uv.lock` and, to fix the Python,
  `.python-version`. The folder names the worker. Its `[project].name` must not be one of
  its packages, or uv takes the project for the package; new workers are named
  `mageml-worker-<name>`.
- **Prepare.** `uv sync --locked` builds the environment from the lock, once per lock, in
  the server's environment cache. A run never installs packages: it looks for the worker of
  every block before the first one, and does not start while one is missing or not prepared.
  `mage run` in a terminal offers to prepare them. Blocks that a condition may skip, and
  those that run on another machine, are checked when they start. Preparing keeps the last
  two environments of a worker and removes older ones.
- **Python.** Without `.python-version`, a worker runs on MageML's Python when its
  `requires-python` allows it, else on the closest version it allows. A `UV_PYTHON` in the
  server's environment does not change it.
- **Runs.** A block in a worker runs in a warm process of that environment: MageML writes
  its inputs, the worker runs the block and writes its outputs, MageML reads them. What it
  prints goes to the block's log; an error comes back with the block's traceback. A
  process that crashes is replaced, one is recycled after 500 blocks or 2 GB of memory,
  and a block that changes directory does not move the next one. `MAGE_WARM_WORKERS=0`
  starts a process per block.

### How values cross

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/diagrams/worker-values.dark.svg">
  <img src="../../../docs/images/diagrams/worker-values.light.svg" alt="Tables cross as Arrow files, JSON values as JSON, NumPy arrays as .npy, other objects as a pickle that only the same packages read" />
</picture>

A block in a worker gets what it would get in MageML's Python: types, missing values,
time zones, categories, indexes and columns of lists come through, tested between pandas
2.2 and pandas 3, and between Python 3.12 and 3.13. A table arrives as what the worker
has: a Polars table reaches a worker without Polars as pandas, and the other way round.
Other Python objects (a fitted model, a set) cross as a pickle, which only Python with
the same packages reads back; return a table or JSON values between workers instead.

A worker sees its own packages and MageML's code, not the packages MageML is installed
with: a block that imports one missing from the worker's `pyproject.toml` fails with the name
to add. The project's folder and the one that holds it come after the installed packages, so
a folder of yours named like a package does not hide it.

## Performance

A worker's blocks run in warm processes: the first block starts a process of the worker,
which stays up for the next ones (and for the editor's next run), so Python's start and
the imports of pandas and pyarrow are paid once. Blocks that run at the same time get
processes of their own; at most four stay idle per worker
(`MAGE_WARM_WORKER_MAX_IDLE`), and an idle one stops after 5 minutes.

Each block in a warm process starts as it would in a new one: when a file of the project
changed (a helper in `utils/`), the project's modules are imported again, and what a block
did to `os.environ`, `sys.path`, `sys.stdout`, `sys.stderr` or its directory is undone. A
block that closes `sys.stdout` only flushes it, and a log handler added again to the same
stream or file is not added twice, so a block that adds one each time it runs logs each
line once. A process killed while idle is replaced for the next block, and a run that is
killed (a block timeout, a scheduler that crashed) stops its worker processes within a
second or two. What a library keeps inside its own module
(`mlflow.set_tracking_uri`) stays for the next block of that worker, as in any Python
process: set it in each block that relies on it. Measured on an M-series Mac:

| | A process per block | Warm processes |
| --- | --- | --- |
| One block on 1,000 rows (pandas, pyarrow) | 228 ms | 5 ms |
| Twenty small blocks in one worker, through the scheduler | 3.4 s | 1.6 s |

Preparing a worker imports its packages once, so the slow first load of new native
libraries (11.6 s for pandas and pyarrow on macOS) happens there, not in the first run.
A million rows of four columns crossing three workers (pandas 2.2, Python 3.13, Polars)
take 4.0 seconds; there, copying the inputs and outputs as Arrow files is the cost, so:

- Keep consecutive blocks that need the same packages in one worker, and blocks that
  MageML's Python can run in MageML's Python.
- Return tables (pandas, Polars, Arrow) between workers, not Python objects.
- The pipeline's **Compile** panel says where a chain of blocks moves between two workers.

## Isolation

- **Memory.** `memory = "4 GiB"` under `[tool.mageml.worker]`, or **Memory limit** in the
  worker's settings, caps what its processes use. A block over it is stopped and fails
  saying how much it used, instead of taking the server's memory; the next block runs in
  a new process. The limit counts resident memory, measured every quarter second.
- **Credentials.** A worker does not get MageML's own credentials: its metadata database
  URL, the keys that sign sessions and downloads, the first owner's password and the
  sign-in providers' secrets. The secrets blocks use, such as `MAGE_SECRET_*` and the
  project's own variables, are there.
- **Processes.** A block's code runs in the worker's process, not MageML's; a crash there
  fails the block and leaves MageML running. The protocol between them is written down in
  `docs/development/worker-protocol.md`, with a conformance suite.

## Caveats

- A block in a worker has only the worker's packages. MageML's connectors (the
  `mage_ai.io` imports of block templates) need theirs: the compile check warns, and the
  error names the package to add.
- Dynamic and replicated blocks run in MageML's Python; compiling refuses them in a worker.
- A worker whose `pyproject.toml` is not TOML (an edit outside MageML, a merge conflict)
  shows as **Broken** with the reason, and opens on its file to fix it; the other workers
  keep working, and a block in it says why it cannot run. A `uv.lock` that cannot be read
  is shown too, and saving the packages locks them anew.
- Tables reach a worker as Arrow: a worker with pandas needs pyarrow (the Workers page
  adds it next to pandas, and says so), a worker with Polars reads Arrow itself, and a
  worker with neither gets values that are not tables only.
- A lock that resolves is not proof the packages work together: an old release can allow
  versions it never ran with. Watch for **Held back** packages, and run the blocks.
- The run's variables reach a worker block as JSON values; others are left out.
- Checking versions and vulnerabilities reads the package index and OSV; on a server
  without the internet, set `UV_DEFAULT_INDEX` to your index.

## Reference

```toml
# python_workers/features/pyproject.toml
[project]
name = "mageml-worker-features"
version = "0"
requires-python = ">=3.12"
dependencies = [
  "feast[redis]>=0.50",
  "pandas>=2.2,<3",
  "pyarrow",
]

[tool.mageml.worker]
label = "Feature store"            # how the editor names it
description = "Online features; pandas 2"
combine = false                    # never combined with other workers
memory = "4 GiB"                   # what its processes may use
```

In `metadata.yaml`, a block selects a worker by name, and a pipeline sets the default for
its Python blocks; `mage` is MageML's own Python:

```yaml
environment:
  worker: features
blocks:
- uuid: online_features
  configuration:
    python_worker: features
- uuid: save_scores
  configuration:
    python_worker: mage
```

```bash
mage workers new features --template feast --label "Feature store"
mage workers list                     # each worker and whether it is prepared
mage workers prepare features         # uv sync --locked into the environment cache
mage workers assign features churn_scores --blocks online_features
mage workers assign features churn_scores --chain online_features   # its whole chain
```

The API behind the page: `/api/python_workers` (list, detail, create, update, delete),
`/api/python_worker_updates` (preview, then apply), `/api/python_worker_audits/<name>`,
`/api/python_worker_combinations` and `/api/python_packages/<name>` (a package's releases).

## Exported services

A [service](../../production/pipeline-services.md) exports the workers its blocks use. Each
worker becomes a virtual environment of its own in the image, built from its `uv.lock`;
a worker on another Python than the image's gets that Python from uv in the image (for a
build without the internet, set `UV_PYTHON_INSTALL_MIRROR` in the `uv-env` secret).

Workers whose packages resolve to the same versions are built as one environment: the
image holds their packages once, and the service runs their blocks in one process, so a
chain of blocks no longer stops between them. Their blocks run with the versions they
would have apart. The export's notes say which workers it combined and how much smaller
the image is. A worker with `combine = false` stays apart, and `MAGE_EXPORT_MERGE_WORKERS=0`
keeps every worker apart. Pipeline runs in MageML do the same (next section).

## Workers that run as one

In pipeline runs (triggers, schedules, the API), workers whose packages resolve together at
the versions their own `uv.lock` files hold run as one environment: one process and one
cold start instead of one per worker, and one environment on disk. Each block runs with the
same package versions it has in its own worker. The notebook always runs a block in its own
worker, so what you test by hand is what that worker declares.

| What | Where |
|---|---|
| Whether a pipeline's workers run as one, and why not | Pipeline settings, **Size and speed**: one line per group, for example "Pipeline runs use Feast worker and Model worker as one environment: same package versions." |
| Check again now (after changing a worker's packages, for example) | **Check now** under that line |
| Which environment a block ran in | The block's log in the run: "Python workers Feast worker, Model worker run as one: same package versions." or "... run apart: pandas 3.0.1 to 2.2.3 in feast." |
| Turn it off for one pipeline | The switch under **Size and speed**, or `worker_merge: false` in the pipeline's `metadata.yaml` |
| Turn it off for one worker | `combine = false` under `[tool.mageml.worker]` in its `pyproject.toml` |
| Turn it off for the server | `MAGE_WORKER_MERGE=off` |

MageML checks whether workers can run as one, and builds their environment, in the
background of the scheduler when a run starts (and of the server when you open the
settings or press **Check now**), never while a run waits: until the environment is ready,
runs use each worker as before. A check or build that fails is shown with its reason and
tried again an hour later, or when a worker's lock changes; a run never fails because of
it. Workers on different Python versions, or whose versions would have to change to go
together, stay apart.

Same versions are not enough on their own: one worker's packages can break another's when
both are installed (a plugin, an optional dependency a library looks for, or a library and
a pandas it was not written for, as Feast and pandas 3). So after building the merged
environment MageML imports all of its packages. A package that fails there but imports in
its own worker keeps the workers apart, and the settings line and the block's log name it:
"... run apart: their packages do not work together: with all of them installed, clashy:
ImportError: ...". A package that fails in its own worker too (it needs a GPU or
credentials) is not the merge's doing and does not stop it. With three or more workers,
the ones that do go together still run as one. When you know two workers must stay apart,
set `combine = false` in one of them.

One environment also means one process for those workers' blocks: they share its memory,
and a crash in one stops the blocks after it in the same process, as blocks of one worker
do.
