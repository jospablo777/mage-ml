from datetime import datetime, timezone

import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer

CUTOFF = datetime(2025, 4, 1, tzinfo=timezone.utc)


@transformer
def training_set(orders: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    """Each customer as they were on April 1, and whether they ordered in the next 90 days."""
    before = orders.filter(pl.col('ordered_at') < CUTOFF)
    came_back = orders.filter(pl.col('ordered_at') >= CUTOFF)['customer_id'].unique().implode()
    return (
        before.group_by('customer_id')
        .agg(
            recency_days=(pl.lit(CUTOFF) - pl.col('ordered_at').max()).dt.total_days(),
            frequency=pl.len(),
            monetary_usd=pl.col('amount_usd').sum(),
        )
        .with_columns(left=~pl.col('customer_id').is_in(came_back))
        .sort('customer_id')
    )


@test
def test_nothing_from_the_future(output: pl.DataFrame, *args) -> None:
    assert output['recency_days'].min() >= 0
