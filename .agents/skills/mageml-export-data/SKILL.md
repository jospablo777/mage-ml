---
name: mageml-export-data
description: Writes block results to tables, files, object storage, Delta tables, streams and syncs, safe to rerun. Use when writing an exporter, choosing a write policy or an upsert, writing files, or stopping a rerun from duplicating rows.
---

# Write results anywhere

An exporter is right when two runs leave the destination as one run does, and a failure
halfway leaves the previous data in place. Pick the destination, then a write with both
properties.

## Use another skill when

| The task | Skill |
| --- | --- |
| Read data, or set up a profile and its credentials | `mageml-connect-data` |
| Copy whole tables or APIs into a destination and keep them current | `mageml-data-integration` |
| A value changes on its way into the destination | `mageml-data-types` |
| Fix rows already written wrong | `mageml-repair-data` |
| Prove the destination holds exactly what the source gave | `mageml-data-correctness` |
| Change a destination table's columns without breaking readers | `mageml-migrate-database` |

## Pick the destination

| Results go to | Write with | More |
| --- | --- | --- |
| A database table | Python `export()`, a SQL block, R `write_table()`, Rust `.write()` | Below; the database's skill (`mageml-postgres`, `mageml-duckdb`, ...) |
| A local file | Python `FileIO`, R `write_file()`, Rust `Storage` | Below |
| S3, GCS, Azure Blob, IBM COS | `S3`, `GoogleCloudStorage`, ... `export()`; R `write_s3()`; Rust `Storage` | [references/destinations.md](references/destinations.md), `mageml-object-storage` |
| A Delta table | `write_deltalake` | [references/destinations.md](references/destinations.md) |
| Kafka and other streams, per message | A stream pipeline's sink | `mageml-stream-pipeline`, `mageml-kafka` |
| A sync's destination (CDC, incremental) | An integration pipeline | `mageml-data-integration` |
| Amplitude | Its exporter | `mageml-amplitude` |
| An HTTP API that serves results | An exported service | `mageml-export-service` |

Profiles and credentials for every destination: `mageml-connect-data`.

## Write policies

| Policy | Python `export(if_exists=)` | SQL block `export_write_policy` | R `write_table(if_exists=)` | Rust `WritePolicy` |
| --- | --- | --- | --- | --- |
| Default | `replace` | `append` | `replace` | none, always given |
| `replace` | Deletes the rows, keeps the table | Deletes the rows, keeps the table | Deletes the rows, keeps the table (`drop_table = TRUE` drops) | Deletes the rows, keeps the table (`WritePolicy::Recreate` drops) |
| `append` | Adds rows, by column name | Adds rows | Adds rows | Adds rows, by column name, cast to the column types |
| `fail` | Stops if the table exists | Stops if the table exists | Stops if the table exists | Stops if the table exists |

- **`append` duplicates on every rerun.** A retry, a backfill or a manual rerun adds the
  same rows again. Use it only with one of the patterns below.
- **Dropping loses grants, indexes and comments**, and a view on the table makes the drop
  fail. Every language keeps the table on `replace` (since 0.9.4; R, Rust and Snowflake
  dropped it before) unless asked: `drop_table_on_replace=True`, `drop_table = TRUE`,
  `WritePolicy::Recreate`. Rust's ClickHouse and MongoDB clients still swap in a new table.
- Each write is one transaction on PostgreSQL in every language: a failure keeps the old
  rows.

## Rerun-safe writes

| Data | Pattern |
| --- | --- |
| Small table, rebuilt each run | `replace` |
| One period per run (a day, a partition) | Delete the period and append it, in one transaction |
| Rows with a key that change | Upsert on the key |
| Events with an id | Upsert with `IGNORE`, or a sync with a primary key |

- **The unit you replace is the unit you can rerun.** Replace a day and a fix reruns one
  day; replace the table and every fix is a full reload.
- **An upsert never deletes.** A row removed at the source stays in the destination. When
  rows can disappear, replace the period, or carry a deleted flag and filter on it.
- **Upserts of several periods go oldest first.** Run out of order, an older period
  overwrites newer values (`mageml-backfills-and-partitions`).

**Replace the run's day** (Python, PostgreSQL). The client leaves `execute()` in an open
transaction; `export()` commits it with the rows, so a failed export keeps the old day:

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from mage_ai.settings.repo import get_repo_path


@data_exporter
def export_orders(orders, **kwargs):
    """Replaces the run's day in analytics.orders, so a rerun writes the day again."""
    day = kwargs['day']
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    with Postgres.with_config(config) as postgres:
        if postgres.table_exists('analytics', 'orders'):
            postgres.execute('DELETE FROM analytics.orders WHERE day = %(day)s', day=day)
        postgres.export(
            orders, 'analytics', 'orders', if_exists='append', allow_reserved_words=True,
        )
```

Pass the day as a typed run variable (`mage run <project> <pipeline> --var day=2026-01-31`,
`mageml-variables`), or take it from the partition (`mageml-backfills-and-partitions`). A
`with` block commits what `execute()` ran when it ends without an error and discards it
after one.

Rust: `Postgres::connect()?.write_after(&[create, delete], &rows, "shop.daily")?` runs the
statements and the append in one transaction (`mageml-rust-blocks`). SQL Server's client
has the same `write_after`.

**Upsert on a key** (Python):

```python
postgres.export(
    customers,
    'analytics',
    'customers',
    if_exists='append',
    unique_constraints=['customer_id'],
    unique_conflict_method='UPDATE',   # or 'IGNORE' to keep the stored row
)
```

- The table needs a unique index on exactly those columns; MageML creates one when it
  creates the table. Without it the error says `ON CONFLICT (...) needs a unique index`.
- `UPDATE` refuses a frame with two rows for one key (PostgreSQL can't update a row twice
  in one statement); deduplicate first (`mageml-transform-data`). `IGNORE` keeps the
  first.
- Upserts work on PostgreSQL, DuckDB, MySQL, SQL Server, Snowflake and BigQuery; not on
  Redshift, ClickHouse or Trino. On PostgreSQL rows go by `INSERT` pages instead of `COPY`,
  so large loads are slower; for millions of rows, replace the period instead.

## Column names and types

- **Reserved words get a `_` prefix** in tables MageML creates in databases other than
  DuckDB and PostgreSQL (which keep them since 0.9.4): `day`, `date`, `name`, `value` and
  `status` become `_day`, `_date`, ... Pass `allow_reserved_words=True` to keep them.
  Appending to an existing table matches either name.
- `overwrite_types={'amount': 'NUMERIC(10, 2)'}` sets a column's type in a new table; for a
  table that lasts, create it yourself with exact types and append.
- Appends cast to the existing columns: a float into an integer column or a long text
  into a short one fails or truncates by the database's rules (`mageml-data-types`).

## Files

```python
from mage_ai.io.file import FileIO

FileIO().export(df, 'output/orders.parquet')                   # format from the extension
FileIO().export(df, 'output/orders.csv.gz')                    # gzip, from the name
```

- Every write goes to a temporary file in the same folder, then a rename: readers never see
  half a file, and a failed write keeps the previous one. R `write_file()` and Rust
  `Storage` write local files the same way; object stores publish an upload only when it
  completes.
- Parquet for data that other tools read (types kept, compressed); CSV only when a person
  or an old tool needs it: it loses types, and nulls become empty strings.
- A path relative to the project resolves against the project folder in every run mode;
  the folder is made when it isn't there (Python, R and Rust alike).
- Write one file per period (`output/day=2026-01-31/orders.parquet`) so a rerun replaces
  its own file.

## Check it

```bash
mage run <project> <pipeline> --var day=2026-01-31     # twice: the counts must not change
mage run <project> <pipeline> --block-uuid <exporter>   # only the exporter, from stored inputs
```

Then count the destination per period, before and after the second run, and compare with
the exporter's input (`mage outputs show <project> <pipeline> <upstream-block>`).
Duplicates after a rerun mean an `append` without a delete or a key.

## Done when

| Claim | Evidence |
| --- | --- |
| A rerun changes nothing | The destination's count for the period is the same after the second `mage run` |
| Nothing is lost | That count equals the exporter's input rows (`mage outputs show`) |
| A failure keeps the old data | The delete and the write are one transaction (one `with` block, `write_after`, `dbWithTransaction`) |
| The policy is deliberate | The exporter names `if_exists` or `export_write_policy`; no default is relied on |
| Names survived | The destination's columns are the frame's (no `_day` for `day`) |

## Gotchas

- **A transaction makes a write whole, not safe to repeat.** A retried `append` inside a
  transaction still doubles the rows; only a replace or a key prevents that.
- **Python `export()` replaces by default.** A template copied without changing
  `if_exists` empties the table on every run; write the policy every time.
- **`execute()` alone was discarded** when the `with` block closed, in older releases
  (PostgreSQL through 0.9.2; MySQL, SQL Server, Oracle, Redshift and Db2 until the release
  after it); there, call `commit()` after it.
- **Delete-then-append is two transactions** where each call commits (R `write_table()`,
  Rust `.execute()` then `.write()`): a failure between them leaves the period empty until
  the rerun. Use `write_after` in Rust and one `DBI::dbWithTransaction()` in R
  ([references/destinations.md](references/destinations.md)).
- **Big writes**: `COPY` (PostgreSQL appends and replaces, Rust's binary `COPY`) is the
  fast path; measure the others with `mageml-optimize-pipeline`.
