# Data exporter blocks (Python)

A data exporter writes its input to a destination. Return the data when another block
follows, which gets it as its input; otherwise return nothing.

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from mage_ai.settings.repo import get_repo_path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def upsert_daily_revenue(revenue, *args, **kwargs):
    """Writes the day's revenue rows; a rerun of the same day replaces them, nothing else."""
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    with Postgres.with_config(config) as postgres:
        postgres.export(
            revenue,
            schema_name='analytics',
            table_name='daily_revenue',
            if_exists='append',
            unique_conflict_method='UPDATE',
            unique_constraints=['region', 'day'],
            index=False,
        )
```

- **Make it safe to run twice.** Runs are retried and backfilled. Upsert on the row's key
  (`unique_conflict_method='UPDATE'` with `unique_constraints`, supported by PostgreSQL,
  MySQL, SQL Server, Snowflake, BigQuery, DuckDB and others), or delete the run's partition
  then insert it. A plain `append` duplicates rows on a rerun.
- **`if_exists` is `'replace'` by default**: it rewrites the whole table with this run's
  rows. Use it only for a table that is rebuilt whole every run.
- **One destination per exporter.** Two writes in one block fail half-way with one done.
- **Files**: write to object storage or a path from a variable, never into the project
  folder, which is code.
- `mage preview` never runs exporters, so previews don't touch the destination.
