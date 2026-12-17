---
name: mageml-transform-data
description: Writes transformations (dedup, joins, windows, reshapes, casts, incremental) in the right place and language. Use when cleaning, combining or aggregating data, choosing SQL, Polars, pandas, R or Rust for a step, or making a transform incremental.
---

# Transform data

A transformer takes its upstream outputs and returns a table. Put each step where the data
is and in the language that does it best, and keep its logic in the block: a reader should
see what the step does without opening a helper.

## Use another skill when

| The task | Skill |
| --- | --- |
| The library's own rules and traps | `mageml-pandas`, `mageml-polars`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` |
| The table's grain, keys, facts and dimensions | `mageml-data-modeling` |
| Which pattern fits (late data, slowly changing rows, sessions) | `mageml-data-engineering-patterns` |
| A value changes type or precision between steps | `mageml-data-types` |
| Write the result to a destination | `mageml-export-data` |
| Geometry, coordinate systems, spatial joins | `mageml-geospatial` |
| The transform is slow | `mageml-optimize-pipeline` |

## Where a step runs

| The data is | Do the step in | Because |
| --- | --- | --- |
| In a database or warehouse | SQL (a SQL block, or the loader's query) | Only the result moves; consecutive SQL blocks chain as one query |
| In files (Parquet, CSV) | DuckDB SQL or Polars lazy scans | Read only the columns and rows used |
| In memory, under a few million rows | pandas or Polars | Simple, fast enough |
| Large, or the heavy part of a pipeline | Polars, or a run of Rust blocks | Lazy plans, least memory |
| Statistics, models, reporting | R (tidyverse) | Its packages |

Group blocks of one language: each switch converts the data (`mageml-pipeline-topologies`).

## Patterns, each checked here

**Latest version of each row** (events, changes, CDC):

```python
import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer


@transformer
def latest_orders(events: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    # The latest version of each order: events sorted by time, the last per order_id kept.
    return events.sort('updated_at').unique(subset='order_id', keep='last').sort('order_id')


@test
def test_one_row_per_order(output, *args) -> None:
    repeated = output.height - output['order_id'].n_unique()
    assert repeated == 0, f'{repeated} orders appear more than once'
```

**Join that can't multiply rows**:

```python
import pandas as pd

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer


@transformer
def orders_with_customers(orders, customers: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    # Each order with its customer's segment; validate='m:1' fails on duplicated customers.
    return orders.to_pandas().merge(customers, on='customer_id', how='left', validate='m:1')


@test
def test_every_order_has_a_segment(output, *args) -> None:
    missing = output['segment'].isna().sum()
    assert missing == 0, f'{missing} orders have no customer segment'
```

**Window** (running totals, ranks, previous values), in SQL:

```sql
-- Each customer's running total of paid orders, in time order.
SELECT
    customer_id,
    order_id,
    amount,
    SUM(amount) OVER (PARTITION BY customer_id ORDER BY updated_at) AS running_total
FROM {{ df_1 }}
WHERE status = 'paid'
ORDER BY customer_id, updated_at
```

Other patterns:

| Need | Polars | SQL |
| --- | --- | --- |
| Latest per key | `.sort(t).unique(subset=k, keep='last')` | `QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) = 1` (DuckDB), `DISTINCT ON (k) ... ORDER BY k, t DESC` (PostgreSQL) |
| Wide to long | `.unpivot(index=..., on=...)` | `UNPIVOT` (DuckDB) |
| Long to wide | `.pivot(on=..., index=..., values=...)` | `PIVOT` (DuckDB), `FILTER (WHERE ...)` aggregates |
| Previous value | `pl.col(x).shift(1).over(k)` | `LAG(x) OVER (PARTITION BY k ORDER BY t)` |
| Casts | `pl.col(x).cast(pl.Int64, strict=True)` | `CAST(x AS BIGINT)`; `TRY_CAST` to find bad values first |
| Group summary | `.group_by(k).agg(...)` | `GROUP BY` |

R blocks do the same with dplyr (`group_by() |> summarise()`, `slice_max()`, `pivot_longer()`),
in R4DS style (`mageml-r-blocks`); Rust blocks with Polars' lazy API (`mageml-rust-blocks`).

## Incremental transforms

Transform only what changed: read the rows past a watermark (`updated_at` greater than the
last run's maximum) or the run's period (`kwargs['execution_date']`, a partition key), and
write with upserts or by replacing that period. Patterns: `mageml-data-engineering-patterns`;
periods: `mageml-backfills-and-partitions`.

## Check every transform

- One `@test` per property: unique keys, no rows lost in a join, totals kept, no unexpected
  nulls, with messages that say what was expected (`mageml-test-pipeline`).
- Data contracts on the output for rules downstream depends on (`mageml-data-quality`).
- `mage outputs show <project> <pipeline> <block>` to look at the result
  (`mageml-analyze-data`).

## Done when

| Claim | Evidence |
| --- | --- |
| The grain is what was asked | A `@test` proves the key is unique (one row per order, per customer and day) |
| No rows were lost or multiplied | A `@test` compares the output's row count, or a total, with the input's |
| Joins found their match | A `@test` counts nulls in the joined columns |
| The result looks right | `mage outputs show <project> <pipeline> <block>`: the rows, columns and types are the ones asked for |
| The logic is in the block | A reader sees the rule in the block's code, not in a helper it calls |

## Gotchas

- **`unique()` without a sort keeps any row**: sort by time first, then keep the last.
- **A join on a non-unique key multiplies rows**: `validate='m:1'` in pandas; in SQL, check
  the key is unique or aggregate first.
- **Floats for money**: keep decimals (`mageml-data-types`).
- **SQL blocks read upstream Python frames as tables** (`{{ df_1 }}`), written first; outside
  production their names get a `dev_` prefix.
