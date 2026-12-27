import pandas as pd
from pandas import DataFrame

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_titanic(**kwargs) -> DataFrame:
    """
    The Titanic's passengers, from a file of the project: blocks run in the project's folder.
    """
    return pd.read_csv('samples/titanic.csv')


@test
def test_output(df) -> None:
    """
    Template code for testing the output of the block.
    """
    assert df is not None, 'The output is undefined'
