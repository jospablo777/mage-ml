---
name: mageml-polars
description: Writes Polars blocks with lazy frames, expressions and the streaming engine, in Python and Rust, on Polars 2. Use when a pandas block is slow or runs out of memory, writing a Polars block, or reading files larger than memory.
---

# Polars blocks

Polars runs a query plan: build it lazily, let it push filters and column choices into the
files it reads, and collect once. MageML runs Polars 2 in Python, and Rust blocks are
Polars too (`mageml-rust-blocks`). Polars 2 removed many names that older examples use, and
its lazy engine no longer keeps row order; the second table lists what to write instead.

## Use another skill when

| The task | Skill |
| --- | --- |
| Decorators, block inputs and outputs, `@test` | `mageml-python-blocks` |
| Polars in a Rust block | `mageml-rust-blocks` |
| Which transformation to write (dedup, joins, windows, incremental) | `mageml-transform-data` |
| Files on S3, GCS or Azure | `mageml-object-storage` |
| Partitioned Parquet, Delta or Iceberg tables | `mageml-data-lake` |
| SQL over the same files | `mageml-duckdb` |
| The block is slow and you don't know where | `mageml-optimize-pipeline` |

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
        .collect()
    )


@test
def test_one_row_per_segment(output, *args) -> None:
    assert output['segment'].is_unique().all(), 'A segment appears twice'


@test
def test_top_share_is_a_share(output, *args) -> None:
    assert output['top_share'].is_between(0, 1).all(), 'A share is outside 0 to 1'
```

- **`scan_*`, not `read_*`**: `scan_parquet`, `scan_csv`, `scan_ndjson` read only the rows
  and columns the plan needs; `read_*` loads everything first.
- **`collect()` runs the streaming engine**, in batches, so the input may be larger than
  memory. The result is held in memory: when the result itself is too large, write it with
  `sink_parquet(path)` and return the path or a small summary.
- **`validate='m:1'`** on joins: a duplicate key fails with `ComputeError` instead of
  multiplying rows.
- **Sort when order matters.** Group-bys, joins and `unpivot` don't keep row order. End
  with `.sort(...)`, or pass `maintain_order` (`join(..., maintain_order='left')`,
  `group_by(..., maintain_order=True)`, `unique(..., maintain_order=True)`).
- Return the `LazyFrame` itself when the table is large: MageML writes it to storage in
  batches, and the next block scans the file. `DuckDB.export()` streams one too, unless it has
  unique constraints.
- MageML bounds how many Parquet row groups Polars reads ahead
  (`POLARS_ROW_GROUP_PREFETCH_SIZE`, twice the threads and at least 16). Lower it when a scan
  of large row groups still takes too much memory.
- `.explain()` prints the plan: check that filters and column choices reach the scan.
  `.collect_schema()` gives the result's columns and types without running the query.
- Two results from one plan: `pl.collect_all([a, b])` runs the shared part once. Two
  separate `collect()` calls run it twice.

## Polars 2 in one table

| Older code | Polars 2 | Write |
| --- | --- | --- |
| `collect(streaming=True)` | Raises; streaming is the default | `collect()`; `collect(engine='in-memory')` for the old engine |
| Relying on row order after a join or group-by | Order is not kept | `.sort(...)` or `maintain_order=` |
| `groupby`, `apply` | Gone | `group_by`, `map_elements` (last resort) |
| `group_by(...).count()`, `pl.count()` | Raise | `.len()`, `pl.len()` |
| `melt(id_vars=, value_vars=)` | Raises | `unpivot(index=, on=)` |
| `with_row_count()` | Raises | `with_row_index()`; the column is `index` |
| `join(how='outer')` | Raises | `how='full'`, with `coalesce=True` for one key column |
| `pl.col('d').cast(pl.Date)` on text | Raises | `.str.to_date()`, `.str.to_datetime(time_zone='UTC')` |
| `read_csv(dtypes=...)` | Raises | `schema_overrides=...` |
| `rolling_sum(n, min_periods=1)` | Raises | `min_samples=1` |
| `replace(mapping, default=...)` | Raises | `replace_strict(mapping, default=...)` |
| `.then('Vodka')`, `.otherwise('none')` | A text is the name of a column | `.then(pl.lit('Vodka'))` |
| `column.dtype is pl.Float64` | Always false: a dtype is an instance | `column.dtype == pl.Float64` |
| `dt.weekday()`, `dt.quarter()` as `UInt32` | `Int8` | Cast where a table or a contract expects another type |
| `str.concat('-')` | Raises | `str.join('-')`; its default delimiter is empty |
| `pivot(columns=...)` | Raises | `pivot(on=...)`; on a `LazyFrame`, also `on_columns=[...]`, the values that become columns |
| `lf.fetch(n)`, `lf.profile()` | Raise | `lf.head(n).collect()`; time the block with `mage run-timeline` |
| `pl.concat([...], how='horizontal')` with different heights | Raises `ShapeError`; it used to pad with nulls | Join on a key instead |
| `pl.col('n').is_in([1.5, 2])` on an integer column | Raises; types must match | Give values of the column's type |
| An `Int64` plus a `UInt64` | `Int128`, not `Float64` | Cast both sides to the type you want first |

Most removed names raise `AttributeRemovedError` or `ArgumentRemovedError` and the message
names the replacement: read it and apply it.

## Expressions instead of Python

| pandas habit | Polars |
| --- | --- |
| `df['x'] = ...` | `.with_columns(x=...)` |
| `groupby().transform('sum')` | `pl.col('amount').sum().over('customer_id')` |
| `np.where`, `np.select` | `pl.when(...).then(...).when(...).then(...).otherwise(...)` |
| `apply(f, axis=1)` | Expressions; `map_elements` only as a last resort (it runs Python per row) |
| `df.loc[mask]` | `.filter(mask)` |
| `drop_duplicates(subset, keep='last')` after a sort | `.sort(...).unique(subset=..., keep='last', maintain_order=True)` |
| `NaN` as the missing value | `null` is missing; `NaN` is a float value. `mean()` of a column with `NaN` is `NaN`: `fill_nan(None)` first |

## Reading from databases and storage

- MageML's clients return Polars with `load(..., polars=True)` (PostgreSQL, DuckDB, MySQL,
  SQL Server, Trino, MongoDB, S3), with exact decimals (`mageml-data-types`).
- Object storage: `pl.scan_parquet('s3://...', storage_options=..., hive_partitioning=True)`
  (`mageml-object-storage`).
- DuckDB and Polars hand frames to each other through Arrow
  (`mageml-duckdb`).

## Done when

| Claim | Evidence |
| --- | --- |
| Filters and column choices reach the files | `.explain()` shows the filter and the column list in the scan, not above it |
| Joins kept the grain | Every join has `validate=`, and a `@test` checks the key is unique |
| The output's order is deliberate | The plan ends in `.sort(...)`, or nothing downstream reads by position |
| The block runs on Polars 2 | `mage run <project> <pipeline>` passes: removed names raise, they don't warn |

## Gotchas

- **Rows come back in another order than last run, or a test on "the first row" fails.**
  Cause: the streaming engine doesn't keep order through joins and group-bys. Fix: sort,
  or `maintain_order=`.
- **`collect()` in the middle of a block** ends the plan's optimizations there; collect
  once, at the end.
- **Python UDFs** (`map_elements`, `map_batches` with Python code) run one thread at a time.
- **Strings with mixed types in CSV** are read by the first rows' type; pass a `schema` or
  `infer_schema_length=None`.
- **A block after a SQL block gets pandas** unless its parameter says otherwise: with
  `def transform(sales: pl.DataFrame, *args, **kwargs)` (or `pl.LazyFrame`) MageML hands it
  over in Polars. Don't write `pl.from_pandas` for it.
- **Nanosecond datetimes** built from Python datetimes outside the years 1677 to 2262 wrap
  around (the year 1 becomes 1754): build such columns in microseconds
  (`pl.Datetime('us')`).
- **A `DeprecationWarning` is a task**: the next major release removes what it names. Run
  tests with `-W error::DeprecationWarning` to find them.
