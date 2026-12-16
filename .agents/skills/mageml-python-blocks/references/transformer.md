# Transformer blocks (Python)

A transformer takes its upstream blocks' outputs as positional arguments, in the order of
its `upstream_blocks`, and returns a new value.

```python
import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def revenue_by_region_and_day(orders: pl.DataFrame, customers: pl.DataFrame, *args, **kwargs):
    """Revenue per region and day; orders of unknown customers count under 'unknown'."""
    return (
        orders.join(customers.select('customer_id', 'region'), on='customer_id', how='left')
        .with_columns(pl.col('region').fill_null('unknown'))
        .group_by('region', 'day')
        .agg(pl.col('amount').sum().alias('revenue'), pl.len().alias('orders'))
        .sort('region', 'day')
    )


@test
def test_one_row_per_region_and_day(output, *args) -> None:
    repeated = output.filter(output.select('region', 'day').is_duplicated())
    assert repeated.is_empty(), (
        f'{repeated.height} rows repeat a region and day: {repeated.head(3).to_dicts()}'
    )
```

- **Don't change an input in place.** Build a new frame (`assign`, `with_columns`, a copy).
  Inputs can be shared in memory when blocks run fused in one process.
- **Name the step in the function and docstring**: what the output is, one row per what.
- **Check joins**: a test that keys stay unique catches a join that multiplies rows.
- **SQL is often the better transformer** when both inputs are tables in the same database:
  `mageml-sql-blocks`.
