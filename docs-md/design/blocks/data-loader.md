# Data loader

*Write your code for fetching data from a remote source or loading it from disk.*

## Example

```python
import io
import pandas as pd
import requests

@data_loader
def load_data_from_api(*args, **kwargs):
    url = 'https://raw.githubusercontent.com/mage-ai/datasets/master/restaurant_user_transactions.csv'

    response = requests.get(url)
    return pd.read_csv(io.StringIO(response.text), sep=',')
```

## How data is passed to other blocks

The object that is returned from the decorated function (e.g. `load_data_from_api`)
will be made available in all blocks that depend on this block.

## Files and relative paths

A relative path in a block, such as `data/orders.parquet`, starts at the MageML project. Python,
SQL, R and Rust blocks run in the project folder in the editor, in triggered runs and with
`mage run`, wherever the server or the command was started from. A DuckDB SQL block's
`read_parquet('data/orders.parquet')` reads the same file. Before 0.9.11, a
triggered run used the folder the server was started from, which in the Docker image is the one
above the project.

## Templates

To read about MageML's data loading clients that interface with popular data
storage systems, see docs on [Data loading](../data-loading.md).
