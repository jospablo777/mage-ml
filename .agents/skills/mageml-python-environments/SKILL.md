---
name: mageml-python-environments
description: Chooses where a Python package goes (MageML's, a pipeline's or a worker's environment) and installs it. Use when a block needs a package or version, raises ModuleNotFoundError, or two pipelines need different versions.
---

# Python environments for blocks

A Python block runs in one of three environments. Pick the narrowest that works:

| Environment | Holds | Runs | Choose it when |
| --- | --- | --- | --- |
| **MageML's own** (the default) | The environment MageML is installed in | Every Python block that chooses nothing else | The package fits MageML's versions (pandas 3, pyarrow, SQLAlchemy 2) and many pipelines use it |
| **A pipeline environment** | A virtual environment built from the pipeline's `requirements.txt` | The pipeline's Python loaders, transformers, exporters and custom blocks | One pipeline needs other versions for all its blocks |
| **A Python worker** | A uv project in `python_workers/<name>/` with its lock | The blocks that choose it, in any pipeline | One block needs another pandas (2), another Python, or heavy libraries kept apart: `mageml-python-workers` |

R and Rust blocks have their own environments (`mageml-r-environment`,
`mageml-rust-environment`).

## Use another skill when

| The task | Skill |
| --- | --- |
| One block or a few need other packages or another Python | `mageml-python-workers` |
| R packages | `mageml-r-packages` |
| Rust crates | `mageml-rust-environment` |
| Install MageML itself | `mageml-setup-project` |
| Packages inside an exported service | `mageml-export-service` |
| Upgrade a library across a major version | `mageml-migrate` |

## MageML's own environment

Change it with uv in a terminal, then restart the server. How depends on how MageML was
installed:

| MageML installed | Add a package |
| --- | --- |
| In a uv project (`uv add mage-ml`) | `uv add scikit-learn`, in that project's folder |
| As a uv tool | `uv tool install mage-ml --with scikit-learn --reinstall` |
| In another environment | `uv pip install --python <its python> scikit-learn` |
| In the container image | A `requirements.txt` at the project root, installed at container start, constrained to MageML's versions (`MAGE_RUNTIME_CONSTRAINTS`); restart the container after a change |

- Keep the project's needs in its `requirements.txt` (and `uv.lock` when it is a uv
  project), so another machine installs the same.
- Never change MageML's own packages (pandas, pyarrow, SQLAlchemy, NumPy) to fit a block:
  a version MageML can't start with leaves no UI to undo it. A block that needs another
  version goes to a worker.
- In a source checkout, `uv sync` removes packages the lock doesn't list; run with
  `uv run --no-sync`, or `uv sync --inexact`.

## A pipeline environment

```text
# pipelines/<pipeline>/requirements.txt
scikit-learn==1.5.2
six==1.16.0
```

```yaml
# pipelines/<pipeline>/metadata.yaml
environment:
  requirements: requirements.txt    # relative to the pipeline's folder; or a list of lines
  python: '3.11'                    # optional; the server's Python by default
```

Or the pipeline's **Settings**, **Pipeline environment requirements**. The first run that
needs it builds it with uv (`Building the pipeline environment ...; later runs reuse it`), in
`~/.cache/mage/environments` (`MAGE_ENVIRONMENTS_DIR` moves it, for example to a volume that
survives restarts). Builds over 30 minutes fail (`MAGE_ENVIRONMENT_BUILD_TIMEOUT_SECONDS`).

- pandas, pyarrow, Polars and NumPy get MageML's versions unless the file pins them; pin a
  version MageML can still read.
- Sensors, callbacks, conditionals, scratchpads, SQL, R and Rust blocks run outside it;
  dynamic and replicated blocks can't run in it yet (they fail saying so).
- An exported service installs the environment's packages and uses its Python; pipelines in
  one service must share an environment.
- A changed requirements file builds a new environment; old ones stay until you delete their
  folders.

## Check it

```python
import sys

import six

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def pinned_versions(*args, **kwargs):
    # The pipeline environment's six, and the interpreter running the block.
    return {'six': six.__version__, 'python': sys.executable}


@test
def test_six_is_the_pinned_one(output, *args) -> None:
    assert output['six'] == '1.16.0', f"expected six 1.16.0, got {output['six']}"
```

`mage run <project> <pipeline>` builds the environment on the first run and runs the test;
`python` in the output is the environment's interpreter, not MageML's.

## Done when

| Claim | Evidence |
| --- | --- |
| The block imports the package | `mage run <project> <pipeline> --block-uuid <block>` passes with no `ModuleNotFoundError` |
| The package is recorded | It is in the project's `requirements.txt` or `uv.lock`, or the pipeline's `requirements.txt`, and committed |
| MageML's own packages are untouched | pandas, pyarrow, NumPy and SQLAlchemy are the versions MageML installed |
| It works where it will run | The same run passes on the server or in the image, not only on this machine |

## Gotchas

- **`ModuleNotFoundError` in a block**: the package is missing from the environment that
  block runs in, which is not always MageML's. Look at the block's environment first
  (pipeline `environment`, block `python_worker`).
- **Two pipelines need different versions**: give one a pipeline environment or a worker;
  never pin MageML's own environment to one pipeline's needs.
- **A pipeline environment block can't import a `mage_ai.io` connector**: add the
  connector's packages to the requirements file; the error names them.
- **Builds need uv** on the server (the MageML image has it) and the package index or
  `UV_DEFAULT_INDEX` on a server without the internet.
