---
name: mageml-pandas
description: Writes pandas blocks for pandas 3 in MageML, with pandas 2 in a worker when a library needs it. Use when writing or fixing a pandas block, a block is slow from row loops, or text, nulls or copies behave unexpectedly.
---

# pandas blocks

MageML runs pandas 3. Its defaults differ from pandas 2: text is a `str` dtype, copies are
lazy (copy-on-write), parsed times are in microseconds, and missing values in integer
columns still turn them into floats unless you ask for nullable types. Code written for
pandas 2 (most examples and most of what you remember) breaks in the ways the first table
lists. Write column-at-a-time code; a loop over rows is the slowest way to do anything.

## Use another skill when

| The task | Skill |
| --- | --- |
| Decorators, block inputs and outputs, `@test` | `mageml-python-blocks` |
| Which transformation to write (dedup, joins, windows, incremental) | `mageml-transform-data` |
| Data larger than memory, or slow group-bys and joins | `mageml-polars`, `mageml-duckdb` |
| A value changes between a database, pandas and a file | `mageml-data-types` |
| A library needs pandas 2 | `mageml-python-workers` |
| The block is slow and you don't know where | `mageml-optimize-pipeline` |

## pandas 3 in one table

| Behavior | pandas 3 (MageML) | What to write |
| --- | --- | --- |
| Text columns | `str` dtype, not `object`; holds only text and missing values (`NaN`) | Compare with `==`, use `.str` methods; test with `pd.api.types.is_string_dtype`, select with `select_dtypes(include='str')`; never `dtype == object` |
| A filtered frame, then assign | Copy-on-write: the original never changes, no `SettingWithCopyWarning` | Assign on the frame you return: `orders = orders.assign(...)` |
| `df[mask]['b'] = 0`, `df['b'][mask] = 0` | Changes nothing, with a `ChainedAssignmentError` warning | `df.loc[mask, 'b'] = 0` |
| `df['a'].fillna(0, inplace=True)` | Changes nothing, same warning | `df = df.fillna({'a': 0})` |
| Times parsed from text (`to_datetime`, `read_csv`) | `datetime64[us]`, not `[ns]` | For epoch seconds: `(times - pd.Timestamp('1970-01-01', tz='UTC')) // pd.Timedelta('1s')`; never `astype('int64')`, which now gives microseconds |
| Frequency names | `'M'`, `'Q'`, `'Y'`, `'H'` raise `ValueError` | `'ME'`, `'QE'`, `'YE'` (period ends), `'MS'` (month start), `'h'`, `'min'`, `'s'` |
| Time zones | `zoneinfo` objects, not `pytz` | `tz_localize`, `tz_convert`; no `tz.localize(...)` |
| Group by a categorical column | Only the categories present | `groupby(..., observed=False)` to get every category |
| `groupby(...).apply(f)` | The frame `f` gets has no key columns | Read the key from `group.name`, or use `agg`, `transform` |
| Integers with a missing value | `float64` | `dtype='Int64'`, or `dtype_backend='pyarrow'` when reading |
| Exact decimals, nested values | Not in NumPy dtypes | Arrow dtypes: `read_parquet(..., dtype_backend='pyarrow')`; database loads with `exact_types=True` (`mageml-data-types`) |

## Vectorized, not row by row

```python
import numpy as np
import pandas as pd


@transformer
def score_orders(orders, customers, **kwargs):
    """Adds each order's segment, its share of the customer's spend, and a size label."""
    orders = orders.merge(
        customers[['customer_id', 'segment']], on='customer_id', how='left',
        validate='many_to_one',            # fails if a customer appears twice
    )
    orders = orders.assign(
        customer_share=orders['amount']
        / orders.groupby('customer_id')['amount'].transform('sum'),
        size=np.select(
            [orders['amount'] >= 100, orders['amount'] >= 20],
            ['large', 'medium'],
            default='small',
        ),
    )
    return orders


@test
def test_shares_of_a_customer_add_up_to_one(output, *args) -> None:
    totals = output.groupby('customer_id')['customer_share'].sum()
    wrong = totals[~np.isclose(totals, 1.0)]
    assert wrong.empty, f'Shares do not add up to 1: {wrong.to_dict()}'


@test
def test_every_order_has_a_segment(output, *args) -> None:
    missing = int(output['segment'].isna().sum())
    assert missing == 0, f'{missing} orders have a customer that is not in customers'
```

| Instead of | Write |
| --- | --- |
| `for _, row in df.iterrows()` | Column expressions; `np.where`, `np.select` |
| `df.apply(f, axis=1)` | The same logic on whole columns |
| `assign(total=lambda d: d['price'] * d['units'])` | `assign(total=pd.col('price') * pd.col('units'))` (pandas 3; keep the lambda in a pandas 2 worker) |
| A loop that appends to a list of frames | Build all, then one `pd.concat` |
| `groupby(...).apply(f)` returning frames | `groupby(...).agg(...)` or `.transform(...)` |
| A Python `set` lookup per row | `isin`, or a merge |
| `merge` without `validate` | `validate='many_to_one'`: a duplicate key fails with `MergeError` instead of multiplying rows |

## Use less memory

| Do | How |
| --- | --- |
| Read only the columns the block uses | `pd.read_parquet(path, columns=[...])`, `pd.read_csv(path, usecols=[...])` |
| Store repeated text once | `astype('category')` for a column with few distinct values |
| Read a CSV larger than memory | `pd.read_csv(path, chunksize=100_000)` and reduce each chunk; or scan it with Polars or DuckDB |
| See what a frame costs | `frame.memory_usage(deep=True).sum()` |

## pandas 2 in a worker

A library that needs pandas 2 (an older ML package, a vendor SDK) runs its blocks in a
Python worker with its own lock (`mageml-python-workers`). Frames cross between pandas 3
blocks and the worker as Arrow, values exact: text arrives as `object` on pandas 2 and as
`str` on pandas 3; nullable integers and zoned times are kept.

## When to switch tools

| Data | Use |
| --- | --- |
| Fits in memory, a few million rows | pandas |
| Larger than memory, or slow group-bys and joins | Polars lazy frames (`mageml-polars`) or DuckDB (`mageml-duckdb`) |
| Already in a database | SQL there (`mageml-sql-blocks`) |

## Done when

| Claim | Evidence |
| --- | --- |
| No assignment is lost to a copy | `mage run <project> <pipeline>` prints no `ChainedAssignmentError` under the block's file name |
| Joins kept the grain | Every `merge` has `validate=`, and a `@test` counts rows or checks the key is unique |
| No row loops | No `iterrows`, `itertuples` or `apply(axis=1)` in the block |
| Types are what the next block expects | `mage outputs show <project> <pipeline> <block>` lists each column's type |

## Gotchas

- **An assignment has no effect.** Cause: it went through two indexing steps
  (`df[mask]['b'] = 0`), and each step is a copy. Fix: one step, `df.loc[mask, 'b'] = 0`.
- **Epoch numbers are 1,000 times too small.** Cause: parsed times are microseconds, and
  `astype('int64')` returns the stored unit. Fix: divide a difference by a `Timedelta`, or
  `.dt.as_unit('ns')` before the cast.
- **`TypeError: Invalid value ... for dtype 'str'`.** Cause: a number or an object was
  assigned into a text column. Fix: convert it first, or cast the column with
  `astype(object)` when it must hold mixed values.
- **A check for text columns finds none.** Cause: `dtype == object` is false for `str`.
  Fix: `pd.api.types.is_string_dtype(column)`.
- **`inplace=True`** doesn't save memory and doesn't chain; return new frames.
- **A `NaN` and a `None`** both read as missing, but a database stores `NaN` as a float
  value; convert before exporting (`mageml-data-types`).
- **Timestamps without a time zone** are ambiguous across servers; keep them in UTC
  (`tz='UTC'`).
- **`df.copy()` everywhere** is no longer needed under copy-on-write; it doubles memory.
