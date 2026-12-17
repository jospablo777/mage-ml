---
name: mageml-duckdb
description: Uses DuckDB in SQL, Python, R and Rust blocks, over its files and Parquet, CSV or S3. Use when reading or writing a DuckDB file, querying files with SQL, hitting a DuckDB lock or version error, or upgrading DuckDB.
---

# DuckDB in MageML

DuckDB is an analytical database that runs inside the block's process and stores a database
in one file. MageML uses it for SQL over local and remote files (Parquet, CSV, JSON), for a
project's own tables, and for development data. Every language reaches the same file: SQL
blocks, Python, R and Rust.

Pick DuckDB for analytics on one machine: tables up to hundreds of millions of rows, files
in a folder or a bucket, a pipeline that runs on a laptop and in CI. Pick PostgreSQL
(`mageml-postgres`) when many processes or users write at once, or other services read the
data while pipelines write it.

## Use another skill when

| The task | Skill |
| --- | --- |
| SQL block configuration in general | `mageml-sql-blocks` |
| Files in buckets, and how to lay them out | `mageml-object-storage`, `mageml-data-lake` |
| Many writers or users at once | `mageml-postgres` |
| Polars over the same files | `mageml-polars` |
| dbt on DuckDB | `mageml-dbt` |
| Spatial SQL | `mageml-geospatial` |
| Masked development samples | `mageml-sanitize-data` |

## Profile

```yaml
# io_config.yaml
default:
  DUCKDB_DATABASE: data/lake.duckdb   # relative to the project, an absolute path,
                                      # :memory:, or md:<name> for MotherDuck
  DUCKDB_SCHEMA: main                 # where tables named without a schema go
  DUCKDB_SETTINGS:                    # SET on every connection, in every language
    memory_limit: 4GB
    temp_directory: tmp/duckdb
motherduck:
  DUCKDB_DATABASE: md:analytics
  MOTHERDUCK_TOKEN: "{{ mage_secret_var('motherduck_token') }}"
```

A relative `DUCKDB_DATABASE` is the project's, from SQL, Python, R and Rust blocks, wherever
the server or `mage run` starts. A new project's `.gitignore` leaves `database`,
`database.wal` and `*.duckdb` files out of git; a database elsewhere needs its own line.

## One writer per file

DuckDB lets one process open a file for writing, or many processes open it read-only, never
both. Inside that process, many threads read and write.

- MageML's connections (SQL blocks, `mage_ai.io.duckdb.DuckDB`, R `db_connect`, Rust
  `DuckDb::connect`) open the file for writing and wait while another process holds it, up to
  `MAGE_DUCKDB_LOCK_TIMEOUT` seconds (300). Then the block fails naming the setting.
- Blocks in separate processes (R and Rust blocks, the engine's workers, a second run) take
  turns at the file. Blocks that should run at the same time get separate files.
- A notebook, a DuckDB shell or a BI tool with the file open blocks every pipeline. Close it,
  or open it with `duckdb.connect(path, read_only=True)` only while no pipeline runs.
- A server that many processes write to is not a DuckDB use case: use PostgreSQL.

## SQL blocks

```yaml
# pipelines/<pipeline>/metadata.yaml
- uuid: daily_revenue
  type: transformer
  language: sql
  upstream_blocks: [load_orders]
  configuration:
    data_provider: duckdb
    data_provider_profile: default
    data_provider_schema: main
    data_provider_table: daily_revenue
    export_write_policy: replace
    exact_numbers: true
```

```sql
-- Revenue per day, read straight from the Parquet files.
SELECT day, SUM(amount) AS revenue, COUNT(*) AS orders
FROM read_parquet('data/orders/*.parquet')
GROUP BY day
```

- **Files are tables.** `read_parquet`, `read_csv` and `read_json` take a path, a glob or a
  list; relative paths start at the project. Remote files and partitioned folders:
  [references/files-and-object-storage.md](references/files-and-object-storage.md).
- **`exact_numbers: true`** passes the block's output to Python with Arrow types: DECIMAL
  stays a decimal, dates stay dates, integers keep their width. Without it, DECIMAL arrives
  as float64.
- **The write policy** defaults to `append`, and the block's output is its whole table:
  use `replace` unless the table is meant to grow (`mageml-sql-blocks`).
- **One query per block.** MageML wraps the block's text as one query, so `SET`, `CREATE`,
  `COPY` and several statements go in a raw block (`use_raw_sql: true`), which runs its
  statements as written:

```sql
-- Raw block: one Parquet folder per day, replaced on each run.
COPY (SELECT * FROM read_parquet('data/orders.parquet'))
TO 'data/orders_by_day' (FORMAT parquet, PARTITION_BY (day), OVERWRITE_OR_IGNORE true);
```

- **Compiled chains.** In production runs, consecutive DuckDB SQL blocks of one profile that
  replace their tables become views, and the last block writes one table from one query
  (`mageml-optimize-pipeline`; 30 million rows went from 20 s to 1 s in MageML's measurement).
  Blocks that append keep their tables.
- **Upstream Python frames** become tables the block reads as `{{ df_1 }}`.

## Python blocks

Use MageML's client: it resolves the project path, waits for the lock, and writes files every
DuckDB version of the project can read. A bare `duckdb.connect()` does none of that.

```python
from os import path

from mage_ai.data_preparation.repo_manager import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.duckdb import DuckDB

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def load_data(*args, **kwargs):
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    with DuckDB.with_config(config) as duck:
        # Orders over the threshold, as a Polars frame with exact decimals.
        return duck.load(
            'SELECT order_id, day, amount FROM main.orders WHERE amount > ?',
            params=[10],
            polars=True,
        )


@test
def test_amounts_over_threshold(output, *args) -> None:
    smallest = output['amount'].min()
    assert smallest is None or smallest > 10, f'expected amounts over 10, got {smallest}'
```

| `load()` option | Returns |
| --- | --- |
| default | pandas through `read_sql`: DECIMAL as float64, integers with NULL as object |
| `exact_types=True` | pandas with Arrow types: exact decimals, nullable integers, lists, UUIDs |
| `polars=True` | Polars; HUGEINT and UHUGEINT as exact 128-bit integers |
| `nullable_integers=True` | pandas, integers as nullable Int64 or UInt64 |

Zoned timestamps arrive in UTC. The Arrow paths read 1,000,000 rows in 0.04 s where the
default takes 4.3 s. `load()` stops at 10,000,000 rows: aggregate in SQL, or page the query.

```python
with DuckDB.with_config(config) as duck:
    duck.export(
        frame,                          # pandas, Polars, a LazyFrame or an Arrow table
        schema_name='main',
        table_name='orders',
        if_exists='append',             # replace is the default for DuckDB
        unique_constraints=['order_id'],
        unique_conflict_method='UPDATE',  # or IGNORE
        allow_reserved_words=True,      # keep day, date, name as they are, not _day
    )
```

Without `allow_reserved_words=True`, export renames columns on a list of SQL reserved words
(`day`, `date`, `name`, `text`, ...) with a leading underscore, so `day` becomes `_day` and
queries that select `day` fail. SQL blocks' upstream tables keep the names as they are.

Export reads the frame through Arrow (types kept, nested values as lists and structs, dicts
in object columns as JSON) and runs in one transaction: a failure leaves the table as it was.
With `UPDATE`, two rows with the same key in one export raise `ValueError` instead of keeping
one silently.

## R and Rust blocks

```r
#* @data_loader
load_data <- function(...) {
  read_sql(
    "SELECT * FROM orders WHERE day >= ?",
    database = "duckdb", profile = "default",
    params = list(as.Date(variable("start_day")))
  )
}
```

`write_table(df, "orders", database = "duckdb", if_exists = "replace")` writes;
`db_connect("duckdb")` gives a DBI connection (close it with `DBI::dbDisconnect()`). The
project's R environment needs the `duckdb` package (`mageml-r-packages`).

```rust
use mage::duckdb::{DuckDb, WritePolicy};
use mage::prelude::*;

fn export_data(totals: DataFrame) -> Result<()> {
    DuckDb::connect()?.write(&totals, "daily_totals", WritePolicy::Replace)?;
    Ok(())
}
```

`DuckDb::connect()?.load(sql)` returns a Polars frame. The `duckdb` feature compiles DuckDB
into the block (minutes, once; `mageml-rust-environment`).

## Other places DuckDB appears

- **Stream sink:** `connector_type: duckdb` with `profile`, `table_name`, `schema_name`;
  it appends by default and keeps its connection between batches.
- **Development data:** `.mage/dev_data/<name>/dev.duckdb` holds masked samples of
  production tables (`mageml-test-pipeline`).
- **dbt:** the DuckDB adapter, with the same one-writer rule.

## Versions

MageML runs on DuckDB 1.5 and 2. The lock installs 1.5, the version R and Rust blocks build
with. On DuckDB 2, MageML writes files in the 1.5 format so every block opens them;
`MAGE_DUCKDB_STORAGE_VERSION=latest` writes DuckDB 2's own format once every language of the
project runs 2. The changes that break block code, and how to upgrade:
[references/versions.md](references/versions.md).

## Done when

| Claim | Evidence |
| --- | --- |
| The file is the project's | `DUCKDB_DATABASE` is a path under the project (or `md:`), and every language opens the same file |
| Nothing else holds the file | A run passes without `Could not set lock on file`; notebooks and shells that had it open are closed |
| Numbers are exact | SQL blocks set `exact_numbers: true`, and loads use `exact_types=True` or `polars=True` |
| Tables hold this run's rows | SQL blocks use `replace`, or the table has a key; a second run leaves the count unchanged |
| Names survived | Exports that keep `day`, `date` or `name` pass `allow_reserved_words=True` |
| Every version opens it | R and Rust blocks (DuckDB 1.5) open a file a Python block wrote |

## Gotchas

- **`Could not set lock on file ... Conflicting lock is held in <program> (PID n)`.** Another
  process has the file. The message names it; close it or wait. See "One writer per file".
- **`version number 69, but we can only read versions between 64 and 68`.** DuckDB 1.5
  opening a file DuckDB 2 wrote in its own format. See references/versions.md.
- **The default file is named `database`.** `mage init` writes `DUCKDB_DATABASE: database`,
  a file in the project root. Name it `data/<name>.duckdb` so it reads as data.
- **`:memory:` is per process.** Each block opens its own; nothing passes between blocks.
  Use a file.
- **Memory.** DuckDB takes up to 80% of the memory it sees by default and spills large
  sorts and joins to disk. Where that is too much (a container, a shared machine), set
  `memory_limit` and `temp_directory` in the profile's `DUCKDB_SETTINGS` (since 0.9.4):
  every SQL, Python, R and Rust block's connection gets them. A `SET` in a raw block holds
  for that block's connection only.
- **`DUCKDB_SETTINGS` refuses credentials** (`s3_secret_access_key`, tokens): keys go in
  environment variables or `CREATE SECRET`, not in `io_config.yaml`.
- **Variables in SQL are text.** `{{ variables("x") }}` is pasted into the query; in Python
  pass `params=` instead.
