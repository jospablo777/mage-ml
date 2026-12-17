---
name: mageml-analyze-data
description: Looks at data before and after writing blocks, from the terminal and the UI, and analyzes it in blocks. Use when exploring a source, checking what a block returned, profiling columns, or answering a question with a pipeline's data.
---

# Look at and analyze data

Look before you write a block (what the source holds), after it runs (what it returned), and
when a result looks wrong (where it changed). Work from the stored outputs: they are exactly
what the next block received.

## Use another skill when

| The task | Skill |
| --- | --- |
| Rules the data must meet | `mageml-data-quality` |
| Find why a run gave wrong data | `mageml-debug-run` |
| A scheduled report or an app on the data | `mageml-reports`, `mageml-data-apps` |
| Personal data: masks and masked samples | `mageml-sanitize-data` |
| SQL over files in place | `mageml-duckdb` |
| Show a person where to click | `mageml-guide-ui` |

## After a run: stored outputs

```bash
mage outputs list <project> <pipeline>                 # the latest completed run's outputs
mage outputs list <project> <pipeline> --run <run_id>
mage outputs show <project> <pipeline> <block> --rows 5
mage outputs show <project> <pipeline> <block> --json  # columns, rows, statistics, head
```

```text
Outputs of two_pandas, run 13:
  load_accounts.output_0   dataframe, 3 rows, 3 columns (account, visits, seen_at)
  legacy_scoring.output_0  dataframe, 3 rows, 5 columns (account, visits, seen_at, score, pandas)
```

`show` prints a table's columns with their Arrow types, the row count, the stored statistics
and the first rows (nullable integers as `<NA>`), or the value of an output that is not a
table. Without `--run` it reads the latest completed run, else the editor's outputs. Compare
a block's output with its upstream block's to find where rows or values changed.

In the UI: a block's output in the editor, and the block runs of a pipeline run, open in
**ColumnAtlas**: every row of the stored output (not a sample) with a profile per column
(numbers: quartiles, mean, zeros, NaN; text: distinct and most frequent values; dates:
range), sorting and filters, and statistics that follow the filters.

## Before writing a block: the source

- **Files in the project** (CSV, TSV, JSON lines, Parquet, Arrow, Excel, compressed, a folder of
  Parquet partitions): click them in the file tree to open them in ColumnAtlas. A CSV's types
  come from its first 10,000 rows; a later value that doesn't fit makes the column text and
  the view names it.
- **A database**: a small loader or SQL block that selects a sample (`LIMIT`, a recent day),
  run in the editor; aggregate in SQL rather than loading the table.
- **Production data you can't read directly**: a masked sample (`mage data sample`,
  `mageml-test-pipeline`) in `.mage/dev_data/`.
- **Files outside the project**: DuckDB reads them in place (`mageml-duckdb`).

## Analysis in blocks

Keep the analysis in the blocks, so it reruns with the data and every step is readable:

```python
import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer


@transformer
def revenue_by_day(orders: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    # Revenue, orders and the average order per day, newest first.
    return (
        orders
        .group_by('day')
        .agg(revenue=pl.col('amount').sum(), orders=pl.len(), average=pl.col('amount').mean())
        .sort('day', descending=True)
    )


@test
def test_no_day_without_orders(output, *args) -> None:
    empty = output.filter(pl.col('orders') == 0).height
    assert empty == 0, f'{empty} days have no orders but appear in the summary'
```

- SQL for aggregations over database tables (`mageml-sql-blocks`); R and the tidyverse for
  statistics and models, in R4DS style (`mageml-r-blocks`); Polars for large tables in Python.
- Check assumptions as `@test`s (no duplicated keys, totals that match the source) instead of
  reading them once in a table (`mageml-data-correctness`).

## Sharing results

| Need | Feature |
| --- | --- |
| A chart next to a block in the editor | The block's chart or ColumnAtlas header distributions |
| A rendered notebook or Quarto report on a schedule | Reports (`reports/<name>/report.yaml`, `mage reports`) |
| An interactive app (Streamlit, Dash, Shiny) on a pipeline's data | Data apps (`apps/<name>/app.yaml`, `mage apps`) |
| A dataset other people rely on | Datasets, with owner and freshness (`mageml-datasets`) |

## Done when

| Claim | Evidence |
| --- | --- |
| You looked at the data itself | `mage outputs show <project> <pipeline> <block> --rows 5` (or the source's sample) was read, not assumed |
| You know its size and shape | The row count, the columns and their types are stated |
| Its problems are named | Nulls, duplicates of the key and out-of-range values are counted, each with its number |
| A finding lasts | Each assumption the next block relies on is a `@test`, not a note |

## Gotchas

- **An output stored on S3 or GCS** (a remote variables folder) shows as a plain table in the
  UI; `mage outputs show` reads local outputs.
- **A list returned by a block is several outputs** (`output_0`, `output_1`, ...): `--output N`
  picks one.
- **Exporters often return nothing**: no stored output to show; look at the destination.
- **The editor's outputs are the last run in the editor**, not a production run's: pass `--run`
  to read a specific run.
