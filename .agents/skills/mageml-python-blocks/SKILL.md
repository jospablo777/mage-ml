---
name: mageml-python-blocks
description: Writes Python blocks of every type with decorators, inputs, outputs and @test checks. Use when writing, fixing or reviewing a Python block, choosing what it returns, or reading data through MageML in Python.
---

# Write MageML Python blocks

A Python block is a file in its type's folder (`data_loaders/`, `transformers/`, ...) named
after its uuid. MageML calls the function marked with the type's decorator, passes it the
upstream blocks' outputs, stores what it returns, then runs the `@test` functions on that.
How the block is wired into a pipeline: `mageml-build-pipeline`.

## Use another skill when

| The task | Skill |
| --- | --- |
| Wire blocks into a pipeline and run it | `mageml-build-pipeline` |
| pandas or Polars rules and traps | `mageml-pandas`, `mageml-polars` |
| Which transformation to write | `mageml-transform-data` |
| Read or write a database, files or an API | `mageml-connect-data`, `mageml-export-data`, `mageml-apis` |
| A package the block imports is missing | `mageml-python-environments`, `mageml-python-workers` |
| Types, errors, logs and linters in block code | `mageml-engineering-practices` |
| The block is in SQL, R or Rust | `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` |

## The shape of a block

```python
import pandas as pd

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def add_order_totals(orders: pd.DataFrame, customers: pd.DataFrame, *args, **kwargs):
    """Each order with its customer's region and the order's total in euros."""
    rate = kwargs.get('eur_rate', 1.0)
    totals = orders.assign(total_eur=orders['quantity'] * orders['unit_price'] * rate)
    return totals.merge(customers[['customer_id', 'region']], on='customer_id', how='left')


@test
def test_order_ids_are_unique(output, *args) -> None:
    repeated = output.loc[output['order_id'].duplicated(), 'order_id'].tolist()
    assert not repeated, f'{len(repeated)} orders appear twice after the join: {repeated[:5]}'


@test
def test_every_order_has_a_region(output, *args) -> None:
    unknown = output.loc[output['region'].isna(), 'customer_id'].unique().tolist()
    assert not unknown, f'{len(unknown)} customers have no region: {unknown[:5]}'
```

- The `if '<decorator>' not in globals()` lines import the decorators when the file runs
  outside MageML (an editor, a linter); MageML provides them itself. Keep them: before 0.9.13
  an import without the `if` left the block without its function, or its tests unrun.
- One decorated function per type decorator. Its name is free; name it after what it does.
- Positional parameters are the upstream outputs, in the order of the block's
  `upstream_blocks`. A loader has none. Always end with `*args, **kwargs`.
- `kwargs` holds the pipeline's variables and runtime variables (`kwargs.get('name',
  default)`), plus `execution_date` (the schedule's date; in `mage run` and the editor, the time the
  run starts, in UTC), `pipeline_uuid`, `block_uuid`
  and `configuration`. Read them with `.get()` and a default.
- `print()` goes to the run's log. `kwargs['logger']` logs with a level
  (`logger.warning('%d rows without a region', n)`), in blocks and `@test` functions.

## Write the logic in the block

A reader learns what a pipeline does by reading its blocks, so the block's file holds the
step itself: the query, the filter, the join, the computation. Small helper functions in
the same file are fine when they keep it readable. Don't reduce a block to a call into
`utils/` or another module: that hides the step. To use one step in several pipelines,
reuse the block (`mageml-reuse-blocks`).

## pandas or Polars

Both are stored as Parquet and reach the next block as the same type. Use Polars for large
tables and heavy group-bys and joins (lower memory, multi-threaded); pandas where a library
needs it. A Polars `LazyFrame` is computed when stored. Don't convert between them inside a
pipeline without a reason: each conversion copies the data.

## What to return

| Return | The next block gets |
| --- | --- |
| A DataFrame (pandas or Polars), a pyarrow Table, a NumPy array | The same type |
| A dict, string or number | The same value (stored as JSON) |
| A list | Each element as a separate output: the next block's first argument is the first element |
| `None` | `{}` |

Return a list only to send several outputs. To pass a list of records as one value, return
a DataFrame or `{'records': records}`. Odd cases (sets, your own classes, generators, values
Parquet can't hold): [references/outputs.md](references/outputs.md).

## Tests

Every function decorated with `@test` runs after the block, with the block's output as its
first argument (and the variables as keyword arguments if it takes `**kwargs`). A failed
`assert` fails the block. `mage run` runs them; so do triggered runs.

- **One check per `@test` function**, named after the rule it checks
  (`test_order_ids_are_unique`). The run lists each test, so a failure names the rule that
  broke; several checks under one decorator stop at the first and hide the others.
- **Every `assert` has an informative message**: what is wrong, how many rows, and a few of
  the offending values. The run's log is often all there is to go on.
- Test what must hold for the next block to be right: keys unique, no unexpected nulls, row
  counts in range, expected columns present.
- Common checks, golden runs and data contracts: `mageml-test-pipeline`.

## Habits from tutorials that fail in production

Most example pipelines on the internet are written to run once. Each habit below works in
a demo and breaks on the first retry, rerun or bad day:

| The habit | What goes wrong | In a MageML block |
| --- | --- | --- |
| `df.to_sql(..., if_exists='append')` | Every retry and rerun adds the rows again | Replace the run's period or upsert by key (`mageml-export-data`) |
| `for _, row in df.iterrows(): insert(row)` | One round trip per row: hours for what takes seconds | One `export()` of the frame; expressions instead of row loops |
| `except Exception as e: log(e)` and carry on | The run is green and the data is missing | Let it raise; retries and alerts are pipeline settings (`mageml-robustness`) |
| A password in a connection string or `config.py` | It is in Git, logs and tracebacks | An `io_config.yaml` profile with a secret (`mageml-connect-data`) |
| Writing `data.csv` in the working folder for the next step | Two runs overwrite each other; types are lost | Return the frame: the next block receives it, stored as Parquet |
| `datetime.now()` to decide what to load | A rerun tomorrow loads another day | A run variable or partition for the period (`mageml-variables`) |
| `SELECT *` into pandas, then filter | Loads what it throws away, and breaks when a column is added | Select the columns and filter in the query |
| A class wrapping `extract()`, `transform()`, `load()` | The pipeline view shows one opaque step | One block per step, the logic in the block |
| `print('done')` as the only check | Nothing fails when the result is empty or wrong | `@test` functions on the output |
| A notebook's global DataFrame used by later cells | Blocks don't share globals | Pass it as an output and an argument |

## Reading and writing data

Loaders and exporters reach databases and storage through `mage_ai.io` classes and a
profile of the project's `io_config.yaml`:

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from mage_ai.settings.repo import get_repo_path

config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
with Postgres.with_config(config) as postgres:
    orders = postgres.load('SELECT * FROM shop.orders WHERE day = CURRENT_DATE - 1')
```

Each connector's class, profile keys and options: `mageml-connect-data`. A secret in code:
`from mage_ai.data_preparation.shared.secrets import get_secret_value`, then
`get_secret_value('<name>')`; never a literal.

## By block type

Read the reference of the block's type before writing it:

| Type | Decorator | Reference |
| --- | --- | --- |
| Data loader | `@data_loader` | [references/data-loader.md](references/data-loader.md) |
| Transformer | `@transformer` | [references/transformer.md](references/transformer.md) |
| Data exporter | `@data_exporter` | [references/data-exporter.md](references/data-exporter.md) |
| Custom | `@custom` | [references/custom.md](references/custom.md) |
| Sensor | `@sensor` | [references/sensor.md](references/sensor.md) |
| Conditional | `@condition` | [references/conditional.md](references/conditional.md) |
| Callback | `@callback` | [references/callback.md](references/callback.md) |
| Dynamic (fan out) | any type, marked dynamic | [references/dynamic.md](references/dynamic.md) |

Every decorator MageML defines: [references/decorators.md](references/decorators.md).

## Check it

```bash
mage run <project> <pipeline> --block-uuid <block>
mage run <project> <pipeline>
```

The first runs the block alone on the outputs its upstream blocks stored last time; the
second runs the pipeline with every test.

## Done when

| Claim | Evidence |
| --- | --- |
| The block runs alone and in the pipeline | Both commands above exit 0 |
| Its output is what the next block expects | `mage outputs show <project> <pipeline> <block>`: the rows, columns and types asked for |
| It is tested | The run prints the block's tests as passed, one `@test` per rule |
| The logic is in the block | The step reads in the block's file, not in a helper it calls |
| A rerun is possible | The period comes from a variable, and no value comes from `datetime.now()` |
| No secret is in code | Credentials come from a profile or `get_secret_value` |

## Gotchas

- **`load()` cuts the result at 10,000,000 rows** and warns in the log (`load returned more
  than its limit`). For larger results aggregate in the database, read in pieces, or pass
  `limit=`. `MAGE_SQL_ROW_LIMIT_POLICY=error` makes a cut result fail the block: set it in
  production.
- **`export()` replaces the table by default** (`if_exists='replace'`). Pass
  `if_exists='append'`, or an upsert (see the data exporter reference), when the table
  holds more than this run's rows.
- **`execution_date` under `mage run` and in the editor is the time the run starts**, in
  UTC, not a period. Take the period from a variable of its own (`kwargs['day']`,
  `--var day=2026-01-31`), so a rerun of a past day is possible.
- **A generator is stored as its type name**, not its items. Return `list(...)`.
- **A DataFrame column of your own objects is pickled**, and SQL blocks can't read a pickled
  frame. Keep columns to plain types when a SQL block comes next.
