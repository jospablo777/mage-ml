# ClickHouse

<img src="https://clickhouse.com/images/ch_gh_logo_rounded.png" alt="ClickHouse: open source distributed column-oriented DBMS" height="200" />

## Add credentials

1. Create a new pipeline or open an existing pipeline.
2. Expand the left side of your screen to view the file browser.
3. Scroll down and click on a file named `io_config.yaml`.
4. Enter the following keys and values under the key named `default` (you can
   have multiple profiles, add it under whichever is relevant to you)

```yaml
version: 0.1.1
default:
  # ClickHouse
  CLICKHOUSE_DATABASE: ...
  CLICKHOUSE_HOST: ...
  CLICKHOUSE_INTERFACE: http
  CLICKHOUSE_PASSWORD: ...
  CLICKHOUSE_PORT: 8123
  CLICKHOUSE_USERNAME: ...
```

---

## Using SQL block

1. Create a new pipeline or open an existing pipeline.
2. Add a data loader, transformer, or data exporter block.
3. Select `SQL`.
4. Under the `Connection` dropdown, select `ClickHouse`.
5. Under the `Profile` dropdown, select `default` (or the profile you added
   credentials underneath).
6. Enter the optional table name of the table to write to.
7. Under the `Write policy` dropdown, select `Replace` or `Append` (please see
   [SQL blocks guide](../../guides/blocks/sql-blocks.md) for more information on write policies).
8. Enter in this test query: `SELECT 1`.
9. Run the block.

---

## Using Python block

1. Create a new pipeline or open an existing pipeline.
2. Add a data loader, transformer, or data exporter block (the code snippet
   below is for a data loader).
3. Select `Generic (no template)`.
4. Enter this code snippet (note: change the `config_profile` from `default` if
   you have a different profile):

```python
from mage_ai.settings.repo import get_repo_path
from mage_ai.io.clickhouse import ClickHouse
from mage_ai.io.config import ConfigFileLoader
from os import path
from pandas import DataFrame

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_data_from_clickhouse(**kwargs) -> DataFrame:
    query = 'SELECT 1'
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'

    return ClickHouse.with_config(ConfigFileLoader(config_path, config_profile)).load(query)
```

5. Run the block.

---

## Date and time columns

A SQL block or `ClickHouse.load()` returns each `DateTime` and `DateTime64` column as the
table defines it: a column with a time zone, `'UTC'` included, comes back zoned in that zone,
and a column without one comes back naive. The exporter writes zoned columns as
`DateTime64(6, 'UTC')`, so a frame written with zoned timestamps comes back zoned in UTC.

Before 0.9.3, a `'UTC'` column came back naive while columns in other zones kept their zone.
Code that compares such a column with a naive timestamp now raises `TypeError`; compare with a
zoned one, such as `pd.Timestamp('2024-01-01', tz='UTC')`. `ClickHouse(..., tz_mode='naive_utc')`
returns UTC columns naive, as before.

---

## Destination table in Data Exporter

If the destination table does not exist, the data exporter creates a table in ClickHouse
with `ENGINE = MergeTree ORDER BY tuple()` and a schema inferred from the data.
However, this may not be optimal for various use cases. Since [table creation](https://clickhouse.com/docs/en/sql-reference/statements/create/table)
in `ClickHouse` can involve numerous details, it is strongly advised to
create the destination table manually before loading data to ensure it
meets specific requirements.

When MageML's export method creates the destination table, you can overwrite specific column types
by using the `overwrite_types` dict setting.

Example:
```python
overwrite_types = {'column_name': 'VARCHAR(255)'}
```

Here is the ClickHouse data exporter code snippet that you can use:

```python
from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.clickhouse import ClickHouse
from pandas import DataFrame
from os import path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_data_to_clickhouse(df: DataFrame, **kwargs) -> None:
    """
    Template for exporting data to a Clickhouse database.
    Specify your configuration settings in 'io_config.yaml'.

    """
    database = 'database_name'  # Specify the name of the schema to export data to
    table_name = 'table_name'  # Specify the name of the table to export data to
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'

    ClickHouse.with_config(ConfigFileLoader(config_path, config_profile)).export(
        df,
        table_name=table_name,
        database=database,
        index=False,  # Specifies whether to include index in exported table
        if_exists='replace',  # Specify resolution policy if table name already exists
        overwrite_types={'column_name': 'VARCHAR(255)'},  # Overwrite column types
    )
```

### Method arguments

| Field name              | Description                                                                                                                                            | Example values              |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------- |
| if_exists               | Specify resolution policy if table name already exists                                                                                                 | "fail"/"replace"/"append" (default: "append") |
| overwrite_types         | Overwrite the column types                                                                                                                             | `{'column1': 'VARCHAR(255)', 'column2': 'INTEGER'}` |
| unique_constraints      | The columns of a key: rows are written by key. A table created for it is a `ReplacingMergeTree` ordered by the key, its key columns not Nullable. | `['id']` |
| unique_conflict_method  | With `unique_constraints`: `UPDATE` replaces the rows of the frame's keys, `IGNORE` keeps them and adds the others. Within the frame the last row of a key wins (`UPDATE`) or the first (`IGNORE`). A key cannot be null. | `'UPDATE'` |

A write by key goes through a staging table: `UPDATE` deletes the table's rows of the
frame's keys (a lightweight delete), then inserts the frame's rows; reads see one row per key
without `FINAL`. Rerunning the block leaves the table as it was.
