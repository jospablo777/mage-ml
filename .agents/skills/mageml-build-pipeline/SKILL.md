---
name: mageml-build-pipeline
description: Creates or changes a batch pipeline from its files and runs it. Use when building or restructuring a pipeline, adding, removing or rewiring blocks, or turning a script into a pipeline.
---

# Build a MageML batch pipeline

A pipeline is a folder `pipelines/<pipeline>/` with a `metadata.yaml` that lists its blocks.
Each block's code is its own file. No command creates either: write the files, check them
with `mage pipelines validate`, run them with `mage run`, and read what they produced with
`mage outputs show`.

## Use another skill when

| The task | Skill |
| --- | --- |
| The requirements aren't settled (sources, freshness, reruns, late data) | `mageml-design-pipeline` first |
| Messages must be processed as they arrive | `mageml-stream-pipeline` |
| Tables or an API are copied into a destination with little logic | `mageml-data-integration` |
| The question is the code inside a block | The language's skill: `mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` |
| An existing script, notebook or DAG becomes a pipeline | `mageml-convert-code` |

## Steps

1. **Find the project and what exists.** The project is the folder with a `metadata.yaml`
   beside `pipelines/` and the block folders.

   ```bash
   mage pipelines list <project>
   mage pipelines show <project> <pipeline>      # an existing pipeline's blocks and settings
   ```

2. **Look at the source data before writing a block**: its columns, types, nulls and
   repeated rows decide the blocks and their tests (`mageml-analyze-data`).

3. **Plan the blocks.** One block per step, named in snake_case after what it produces
   (`load_orders`, `revenue_by_day`, `save_revenue_by_day`). Pick the type by the step's role:

   | Role | Type | Folder |
   | --- | --- | --- |
   | Read from a source | `data_loader` | `data_loaders/` |
   | Reshape, join, compute | `transformer` | `transformers/` |
   | Write to a destination | `data_exporter` | `data_exporters/` |
   | Anything else | `custom` | `custom/` |
   | Wait for something (a file, a partition) | `sensor` | `sensors/` |
   | Decide whether blocks run | `conditional` | `conditionals/` |
   | React to a block's success or failure | `callback` | `callbacks/` |

   Python is the default language. Use SQL to query a database where the data is, R for
   statistics and plots, Rust for heavy computation on large tables.

4. **Write `pipelines/<pipeline>/metadata.yaml` and each block's file**, as in the example
   below. A block's file is `<folder>/<block uuid>.<extension>` with the extension of its
   language: `py`, `sql`, `r` (lowercase), `rs`. A uuid with a slash is a subfolder:
   `sales/load_orders` is `data_loaders/sales/load_orders.py`.

5. **Validate**, and fix every problem it names:

   ```bash
   mage pipelines validate <project> <pipeline>
   ```

6. **Run it.** `mage run` runs the blocks in order, then their tests, and records the run. It
   exits with 0 when every block and test passed, 1 otherwise. On a failure, follow
   `mageml-debug-run`.

   ```bash
   mage run <project> <pipeline>
   ```

7. **Read what each block produced.** A run that exits 0 can still be wrong: check the row
   count, the columns and types, and the first rows against what was asked.

   ```bash
   mage outputs show <project> <pipeline> <block> --rows 5
   ```

8. **Change one block at a time.** Run a single block on the outputs its upstream blocks
   stored in the last run, or preview what a code change does to the data:

   ```bash
   mage run <project> <pipeline> --block-uuid <block>
   mage preview <project> <pipeline>
   ```

   `mage preview` reruns the changed blocks and the ones after them on a past run's inputs
   and compares their outputs; exporters don't run, so nothing is written.

## A complete pipeline

Daily revenue from a shop's orders. It runs as written on the sample data
(`mage examples retail <project>` writes `data/shop/orders.parquet`; some rows repeat, as in
a real export). Copy its shape: a loader, a transformer, an exporter, tests on each output.

```yaml
# pipelines/daily_revenue/metadata.yaml
uuid: daily_revenue
type: python
blocks:
- uuid: load_orders
  type: data_loader
  language: python
- uuid: revenue_by_day
  type: transformer
  language: python
  upstream_blocks: [load_orders]
- uuid: save_revenue_by_day
  type: data_exporter
  language: python
  upstream_blocks: [revenue_by_day]
```

`type: python` means a batch pipeline, whatever its blocks' languages. MageML works out
`downstream_blocks` from `upstream_blocks`; leave them out. When you edit a file the editor
wrote, keep the keys you don't change.

```python
# data_loaders/load_orders.py
import polars as pl

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_orders(*args, **kwargs) -> pl.DataFrame:
    """The shop's orders as exported: one row per order, some rows repeated."""
    return pl.read_parquet('data/shop/orders.parquet')


@test
def test_there_are_orders(output, *args) -> None:
    assert output.height > 0, 'the orders file has no rows'


@test
def test_every_order_has_an_id(output, *args) -> None:
    missing = output['order_id'].null_count()
    assert missing == 0, f'{missing} orders have no order_id'
```

```python
# transformers/revenue_by_day.py
import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

RATES_TO_USD = {'USD': 1.0, 'EUR': 1.08, 'CRC': 0.0019}


@transformer
def revenue_by_day(orders: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    """One row per day: completed orders and their revenue in USD. Repeated rows count once."""
    return (
        orders.unique()
        .filter(pl.col('status') == 'completed')
        .with_columns(
            day=pl.col('ordered_at').dt.date(),
            amount_usd=pl.col('amount') * pl.col('currency').replace_strict(RATES_TO_USD),
        )
        .group_by('day')
        .agg(orders=pl.len(), revenue_usd=pl.col('amount_usd').sum().round(2))
        .sort('day')
    )


@test
def test_one_row_per_day(output, *args) -> None:
    repeated = output.filter(pl.col('day').is_duplicated())['day'].to_list()
    assert not repeated, f'{len(repeated)} days have more than one row: {repeated[:5]}'


@test
def test_revenue_is_not_negative(output, *args) -> None:
    negative = output.filter(pl.col('revenue_usd') < 0)
    assert negative.is_empty(), f'{negative.height} days have negative revenue'
```

```python
# data_exporters/save_revenue_by_day.py
import polars as pl

from mage_ai.io.file import FileIO

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_revenue_by_day(daily: pl.DataFrame, *args, **kwargs) -> None:
    """Replaces output/revenue_by_day.parquet: running again leaves the same file."""
    FileIO().export(daily, 'output/revenue_by_day.parquet')
```

What the checks print when it is right:

```text
$ mage pipelines validate shop daily_revenue
✔ daily_revenue is valid: 3 blocks, every upstream block found, no cycle, every file there, every Python file parses.

$ mage run shop daily_revenue
Block                 Seconds  Tests
load_orders              0.27  2/2 passed
revenue_by_day           0.04  2/2 passed
save_revenue_by_day      0.00  -
4 tests in 3 blocks, all passed.
Recorded as pipeline run 1 (mage run-diff, mage reproduce).
Pipeline run completed.

$ mage outputs show shop daily_revenue revenue_by_day --rows 3
365 rows, 3 columns, 4464 bytes as Parquet
  day: date32[day]
  orders: uint32
  revenue_usd: double
       day  orders  revenue_usd
2024-07-01      82      5770.18
2024-07-02      66      4086.10
2024-07-03      93      6083.77
```

The same pipeline in pandas, SQL, R or Rust changes only the block files
(`mageml-pandas`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks`); to a
database table instead of a file, only the exporter (`mageml-export-data`).

## Done when

A pipeline that exits 0 is not yet a good pipeline. Check each line and show the evidence:

| A good pipeline | Evidence |
| --- | --- |
| Is valid | `mage pipelines validate` prints `✔ ... is valid` |
| Runs, and its tests pass | `mage run` exits 0 and prints `N tests in M blocks, all passed` |
| Tests every block that produces data | No `-` in the Tests column of a loader or transformer; one check per `@test` (`mageml-test-pipeline`) |
| Produces what was asked | `mage outputs show`: the row count, columns, types and first rows match the request |
| Can run twice | Run it again: the destination has the same rows, not double (`mageml-export-data`) |
| Reads its period from a variable | No date written in the code; `--var day=...` or partitions (`mageml-variables`) |
| Shows its logic | Each block's file holds its step, with a docstring that says what a row is |
| Keeps secrets out | No password, token or key in a file (`mageml-connect-data`) |

Before it goes to production, run the full checklist of `mageml-review-pipeline`, then
schedule it with `mageml-triggers`.

## Gotchas

- **A block's file shows what the block does.** Write the step's logic in the block: the
  query, the join, the computation. A block that only calls a function from `utils/` hides
  its meaning from whoever reads the pipeline. To share a step between pipelines, reuse the
  block itself (`mageml-reuse-blocks`).
- **Arguments follow `upstream_blocks`.** A block with `upstream_blocks: [orders, customers]`
  gets the orders output as its first argument and the customers output as its second.
  Reordering the list swaps them.
- **Paths are the project's.** A relative path in a block (`data/shop/orders.parquet`) is
  read from the project folder in every kind of run. An exporter's folder is made when it
  isn't there.
- **`execution_date` in `mage run` is now.** Triggered runs get their schedule's date; `mage
  run` and the editor get the time the run starts, in UTC. To run a past period, pass a
  variable of its own (`kwargs.get('day')`, `--var day=2026-01-31`).
- **A returned list is several outputs.** Return a DataFrame, or a dict such as
  `{'records': [...]}`, to pass a list on as one value. The run log warns when this happens.
- **A block file can belong to several pipelines.** Editing it changes all of them. Before
  editing, find who uses it: `grep -lw "uuid: <block>" <project>/pipelines/*/metadata.yaml`.
  To change it for one pipeline only, copy the file under a new uuid.
- **Outputs are stored outside the project**: `mage config <project>` shows the folder
  (`variables_dir`, `~/.mage_data/<project>` by default). Downstream blocks and `--block-uuid`
  runs read them from there. A run that keeps 1 GB or more says so; `clean_after_success: true`
  in the pipeline's `metadata.yaml` removes the outputs of runs that complete
  (`mageml-free-disk-space`).
- **Block uuids are unique in a pipeline** and are the file names. Renaming a block means
  renaming its file and every `upstream_blocks` entry that names it.
- **`mage run` runs on this machine.** It retries as `retry_config` says (`--no-retry` for
  one attempt); approval steps, timeouts and executors apply only to triggered runs
  (`mageml-architecture` compares the three ways to run).

## More

- Every key of `metadata.yaml` (retries, concurrency, resources, executors, variables):
  `mageml-configure-pipeline`.
- Branches, sensors, conditionals and dynamic blocks: `mageml-control-flow`.
- Draw the wiring: `mage pipelines graph <project> <pipeline>`.
- The words (run, trigger, partition, output) and where each feature is: `mageml-concepts`.
