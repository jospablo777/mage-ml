# Run Python workers as one

*Two Python workers with the same package versions, one environment in pipeline runs.*

Pipeline runs use Python workers whose packages resolve at the same versions as one
environment: one process and one cold start for their blocks instead of one per worker
([how it works](python-workers.md#workers-that-run-as-one)). This tutorial
makes two such workers, a pipeline that uses both, and reads where its blocks ran.

## 1. Two workers with the same packages

Add two workers (**Workers** in the sidebar, **Add a worker**, or the files below in
`python_workers/`), each with its own reason to exist: one for loading, one for features.
Both pin the same pandas and pyarrow.

```toml
[project]
name = "loading-worker"
version = "0"
requires-python = ">=3.12,<3.13"
dependencies = ["pandas==2.3.3", "pyarrow==22.0.0"]

[tool.mageml.worker]
label = "Loading worker"
```

```toml
[project]
name = "features-worker"
version = "0"
requires-python = ">=3.12,<3.13"
dependencies = ["pandas==2.3.3", "pyarrow==22.0.0"]

[tool.mageml.worker]
label = "Features worker"
```

Run `uv lock` in each folder (the Workers page does it when you save).

## 2. A pipeline that uses both

A loader in the loading worker and a transformer in the features worker:

```python
import pandas as pd

@data_loader
def load_orders(*args, **kwargs):
    return pd.DataFrame({'order_id': range(1, 6), 'amount': [12.5, 8.0, 30.0, 4.5, 16.0]})
```

```python
@transformer
def add_tax(orders, *args, **kwargs):
    return orders.assign(with_tax=(orders['amount'] * 1.13).round(2))
```

Choose each block's worker in its header (**Run in**): `loading` for `load_orders`,
`features` for `add_tax`.

## 3. See that they run as one

Open the pipeline's **Settings**, **Size and speed**. MageML checks the two workers and
prepares their shared environment in the background; a moment later the line reads:

```text
Pipeline runs use Features worker and Loading worker as one environment: same package versions.
```

## 4. Run it and read the log

Run the pipeline from a trigger (or **Run@once**). In the run, open `add_tax`'s log:

```text
Python workers Features worker and Loading worker run as one: same package versions.
```

The notebook still runs each block in its own worker, so `add_tax` there sees only the
features worker's packages.

## 5. When they stop running as one

Change pandas in the features worker to `pandas==2.2.3` and lock it again. The two workers
now need different pandas versions, so pipeline runs use each worker apart, and the
settings and the block's log say why, with uv's explanation after the colon:

```text
Pipeline runs keep Features worker and Loading worker apart: Because you require pandas==2.2.3 and pandas==2.3.3, we can conclude that your requirements are unsatisfiable.
```

Workers can also stay apart with the same versions: after building their merged
environment MageML imports every package in it, and a package that fails there but
imports in its own worker means the two do not work together (as Feast and pandas 3). The
line then reads "... apart: their packages do not work together: with all of them
installed, ..." with the package and its error. See
[Workers that run as one](python-workers.md#workers-that-run-as-one).

To keep workers apart on purpose: the switch under **Size and speed** for this pipeline,
`combine = false` under `[tool.mageml.worker]` for one worker, or `MAGE_WORKER_MERGE=off`
for the server.
