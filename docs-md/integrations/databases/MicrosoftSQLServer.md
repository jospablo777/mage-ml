# Microsoft SQL Server

![](https://www.commvault.com/wp-content/uploads/2019/08/sql-server_logo.jpg)

## Add credentials

1. Create a new pipeline or open an existing pipeline.
2. Expand the left side of your screen to view the file browser.
3. Scroll down and click on a file named `io_config.yaml`.
4. Enter the following keys and values under the key named `default` (you can
   have multiple profiles, add it under whichever is relevant to you)

```yaml
version: 0.1.1
default:
  MSSQL_DATABASE: database
  MSSQL_SCHEMA: schema
  MSSQL_DRIVER: pymssql
  MSSQL_HOST: host
  MSSQL_PASSWORD: password
  MSSQL_PORT: 1433
  MSSQL_USER: SA
```

> [!NOTE]
> MageML's SQL Server client has no SSH tunnel option.

## Dependencies

The client connects with pymssql (`mage-ml[mssql]`, in the image): its wheels carry FreeTDS,
an open source client for SQL Server's protocol, so no ODBC driver is needed. Exported
services connect the same way, and `exact_types` and `polars` loads use MageML's Rust
client, which needs neither.

To connect through an ODBC driver instead, install it and pyodbc
(`uv pip install "mage-ml[mssql-odbc]"`) and name the driver in `MSSQL_DRIVER`, such as
`ODBC Driver 18 for SQL Server`. MageML's image has no ODBC driver: a profile that names
one connects with pymssql and says so. To have the driver, build an image on top of
MageML's and install it there, following
[Microsoft's instructions](https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server).
The dbt adapters `dbt-sqlserver` and `dbt-synapse` need that driver too.

---

## Using SQL block

1. Create a new pipeline or open an existing pipeline.
2. Add a data loader, transformer, or data exporter block.
3. Select `SQL`.
4. Under the `Connection` dropdown, select `Microsoft SQL Server`.
5. Under the `Profile` dropdown, select `default` (or the profile you added
   credentials underneath).
6. Enter the schema and optional table name of the table to write to.
7. Under the `Write policy` dropdown, select `Replace` or `Append` (please see
   [SQL blocks guide](../../guides/blocks/sql-blocks.md) for more information on write policies).
8. Enter in this test query: `SELECT 1`.
9. Run the block.

<br />

## Using Python block

1. Create a new pipeline or open an existing pipeline.
2. Add a data loader, transformer, or data exporter block (the code snippet
   below is for a data loader).
3. Select `Generic (no template)`.
4. Enter this code snippet (note: change the `config_profile` from `default` if
   you have a different profile):

```python
from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.mssql import MSSQL
from os import path
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_data_from_mssql(*args, **kwargs):
    """
    Template for loading data from a MSSQL database.
    Specify your configuration settings in 'io_config.yaml'.
    Set the following in your io_config:

    Docs: /integrations/databases/MicrosoftSQLServer
    """
    query = 'Your MSSQL query'  # Specify your SQL query here
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'

    with MSSQL.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        return loader.load(query)
```

5. Run the block.

### Exact types and Polars

`loader.load(query)` builds the frame with pandas `read_sql`: integer columns with NULLs
become floats and decimals become floats. `exact_types=True` returns pyarrow-backed columns
built from SQL Server's column types, and `polars=True` a Polars DataFrame with the same
types:

```python
with MSSQL.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
    orders = loader.load('SELECT * FROM dbo.orders', polars=True)
```

| SQL Server | Column |
| --- | --- |
| `tinyint`, `smallint`, `int`, `bigint` | UInt8, Int16, Int32, Int64, NULLs kept |
| `bit` | Boolean |
| `real`, `float` | Float32, Float64 |
| `decimal(p, s)`, `numeric(p, s)` | `Decimal(38, s)`, exact |
| `money`, `smallmoney` | `Decimal(38, 4)`, exact |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `xml` | String |
| `uniqueidentifier` | String, in capitals |
| `binary`, `varbinary`, `image` | Binary |
| `date`, `time` | Date, Time |
| `datetime`, `smalldatetime`, `datetime2` | Datetime in microseconds, naive |
| `datetimeoffset` | Datetime in microseconds, UTC |

These loads read through the Rust client of Rust blocks (`mage::mssql`), over TDS without
an ODBC driver, on a connection of their own: they see committed data, not changes this
client has not committed. They take no `params`; write the values into the query. The
profile's `MSSQL_AUTHENTICATION` must be a SQL Server login. A named instance
(`host\instance`) is not found by its name: set `MSSQL_HOST` to the host and `MSSQL_PORT`
to the instance's port. `sql_variant` and CLR columns
(`geography`) fail with their reason: select a `CAST` of them.

### Export a dataframe

Here is an example code snippet to export a dataframe to MSSQL:

```python
from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.mssql import MSSQL
from pandas import DataFrame
from os import path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_data_to_mssql(df: DataFrame, **kwargs) -> None:
    """
    Template for exporting data to a MSSQL database.
    Specify your configuration settings in 'io_config.yaml'.
    Set the following in your io_config:

    Docs: /integrations/databases/MicrosoftSQLServer
    """
    schema_name = 'dbo'  # Specify the name of the schema to export data to
    table_name = 'your_table_name'  # Specify the name of the table to export data to
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'

    with MSSQL.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        loader.export(
            df,
            schema_name,
            table_name,
            index=False,  # Specifies whether to include index in exported table
            if_exists='replace',  # Specify resolution policy if table name already exists
            fast_execute=True,  # Use fast_executemany option to speed up bulk inserting rows
            unique_conflict_method='UPDATE',  # Specify method to resolve row conflicts
            unique_constraints=['col'],
        )
```

Without `unique_conflict_method`, the frame is written through MageML's Rust client by
TDS bulk load: the schema, the table's `DROP` and `CREATE` for `replace`, and the rows in
one transaction, so a failed export leaves the table as it was. 100,000 rows of five
columns took 0.9 s against 43 s with `fast_execute=False` (Babelfish for PostgreSQL). New
tables get `NVARCHAR(MAX)` text (`NVARCHAR(450)` for a unique key's text columns),
`FLOAT`, `BIGINT`, `BIT`, `DATETIME2`, and objects and lists as JSON text. With
`unique_conflict_method: UPDATE`, rows go through SQLAlchemy and `MERGE` (which Babelfish
lacks); a frame Arrow cannot hold (a column of mixed types) also goes through SQLAlchemy.
`MAGE_MSSQL_NATIVE_EXPORTS=off` turns the Rust client off for exports.

<br />

6. Custom types

To overwrite a column type when running a python export block, simply specify the column name and type in the `overwrite_types` dict in data exporter config

Here is an example code snippet:

```python
from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.mssql import MSSQL
from pandas import DataFrame
from os import path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_data_to_mssql(df: DataFrame, **kwargs) -> None:
    """
    Template for exporting data to a MSSQL database.
    Specify your configuration settings in 'io_config.yaml'.
    Set the following in your io_config:

    Docs: /integrations/databases/MicrosoftSQLServer
    """
    schema_name = 'dbo'  # Specify the name of the schema to export data to
    table_name = 'your_table_name'  # Specify the name of the table to export data to
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'
    overwrite_types = {'column_name': 'VARCHAR(255)'}

    with MSSQL.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        loader.export(
            df,
            schema_name,
            table_name,
            index=False,  # Specifies whether to include index in exported table
            if_exists='replace',  # Specify resolution policy if table name already exists
            overwrite_types=overwrite_types,
        )
```

<br />

## Troubleshooting errors

### `error: ODBC SQL type -155 is not yet supported.`

ODBC type -155 is SQL Server's `datetimeoffset` (datetime with time zone). If a query
raises this error, change the column to a `datetime` type.
