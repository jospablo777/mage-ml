import polars as pl

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def requested_customers(*args, **kwargs) -> pl.DataFrame:
    return pl.DataFrame(kwargs['rows'])
