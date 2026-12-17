---
name: mageml-polars
description: Writes Polars blocks with lazy frames, expressions and the streaming engine, in Python and Rust, on Polars 2. Use when a pandas block is slow or runs out of memory, writing a Polars block, or reading files larger than memory.
---

# Polars blocks

Polars runs a query plan: build it lazily, let it push filters and column choices into the
files it reads, and collect once. MageML runs Polars 2 in Python, and Rust blocks are
Polars too (`mageml-rust-blocks`).

## A lazy block

```python
import datetime as dt

import polars as pl


@transformer
def revenue_by_segment(customers, **kwargs):
    """The run's day of orders, joined to segments, summed per segment."""
    day = dt.date.fromisoformat(kwargs['day'])
    return (
        pl.scan_parquet('data/orders/*.parquet')
        .filter(pl.col('ordered_at').dt.date() == day)
        .join(pl.from_pandas(customers).lazy(), on='customer_id', how='left', validate='m:1')
        .with_columns(
            share=pl.col('amount') / pl.col('amount').sum().over('segment'),
        )
        .group_by('segment')
        .agg(orders=pl.len(), revenue=pl.col('amount').sum(), top_share=pl.col('share').max())
        .sort('segment')
        .collect(engine='streaming')
    )
```

- **`scan_*`, not `read_*`**: `scan_parquet`, `scan_csv`, `scan_ndjson` read only the rows
  and columns the plan needs; `read_*` loads everything first.
- **`collect(engine='streaming')`** runs in batches, for data larger than memory.
- **`validate='m:1'`** on joins: a duplicate key fails instead of multiplying rows.
- **Sort when order matters**: group-bys and the streaming engine don't keep row order.
- A block may also return the `LazyFrame` itself; MageML collects it to store the output.
- `.explain()` prints the plan: check that filters reach the scan.

## Expressions instead of Python

| pandas habit | Polars |
| --- | --- |
| `df['x'] = ...` | `.with_columns(x=...)` |
| `groupby().transform('sum')` | `pl.col('amount').sum().over('customer_id')` |
| `np.where`, `np.select` | `pl.when(...).then(...).when(...).then(...).otherwise(...)` |
| `apply(f, axis=1)` | Expressions; `map_elements` only as a last resort (it runs Python per row) |
| `df.loc[mask]` | `.filter(mask)` |

## Reading from databases and storage

- MageML's clients return Polars with `load(..., polars=True)` (PostgreSQL, DuckDB, MySQL,
  SQL Server, Trino, MongoDB, S3), with exact decimals (`mageml-data-types`).
- Object storage: `pl.scan_parquet('s3://...', storage_options=..., hive_partitioning=True)`
  (`mageml-object-storage`).
- DuckDB and Polars hand frames to each other through Arrow
  (`mageml-duckdb`).

## Polars 2

- Nanosecond datetimes built from Python datetimes outside the years 1677 to 2262 wrap
  around (the year 1 becomes 1754): build such columns in microseconds
  (`pl.Datetime('us')`).
- Treat a `DeprecationWarning` as a task: the next major release removes what it names.
  Run blocks with `-W error::DeprecationWarning` in tests to find them.

## Gotchas

- **`collect()` in the middle of a block** ends the plan's optimizations there; collect
  once, at the end.
- **Python UDFs** (`map_elements`, `map_batches` with Python code) run one thread at a time.
- **Strings with mixed types in CSV** are read by the first rows' type; pass a `schema` or
  `infer_schema_length=None`.
- **`pl.from_pandas`** copies object columns; read with Polars from the start when you can.
