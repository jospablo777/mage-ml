---
name: mageml-pandas
description: Writes pandas blocks for pandas 3 in MageML, with pandas 2 in a worker when a library needs it. Use when writing or fixing a pandas block, a block is slow from row loops, or text, nulls or copies behave unexpectedly.
---

# pandas blocks

MageML runs pandas 3. Its defaults differ from pandas 2: text is a `str` dtype, copies are
lazy (copy-on-write), and missing values in integer columns still turn them into floats
unless you ask for nullable types. Write column-at-a-time code; a loop over rows is the
slowest way to do anything.

## pandas 3 in one table

| Behavior | pandas 3 (MageML) | What to write |
| --- | --- | --- |
| Text columns | `str` dtype (Arrow-backed), not `object` | Compare with `==`, use `.str` methods; don't test `dtype == object` |
| A filtered frame, then assign | Copy-on-write: the original never changes, no `SettingWithCopyWarning` | Assign on the frame you return: `orders = orders.assign(...)` |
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
```

| Instead of | Write |
| --- | --- |
| `for _, row in df.iterrows()` | Column expressions; `np.where`, `np.select`, `Series.case_when` |
| `df.apply(f, axis=1)` | The same logic on whole columns |
| A loop that appends to a list of frames | Build all, then one `pd.concat` |
| `groupby(...).apply(f)` returning frames | `groupby(...).agg(...)` or `.transform(...)` |
| A Python `set` lookup per row | `isin`, or a merge |
| `merge` without `validate` | `validate='many_to_one'`: a duplicate key fails instead of multiplying rows |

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

## Gotchas

- **`inplace=True`** doesn't save memory and doesn't chain; return new frames.
- **A `NaN` and a `None`** both read as missing, but a database stores `NaN` as a float
  value; convert before exporting (`mageml-data-types`).
- **Timestamps without a time zone** are ambiguous across servers; keep them in UTC
  (`tz='UTC'`).
- **`df.copy()` everywhere** is no longer needed under copy-on-write; it doubles memory.
