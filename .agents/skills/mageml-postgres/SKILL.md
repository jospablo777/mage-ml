---
name: mageml-postgres
description: Uses PostgreSQL in every block language, in syncs and CDC, streams, and as the metadata database. Use when a pipeline reads or writes PostgreSQL, sets up logical replication, or moves metadata to PostgreSQL.
---

# PostgreSQL in MageML

## Use another skill when

| The task | Skill |
| --- | --- |
| Profiles, secrets and TLS for any database | `mageml-connect-data` |
| Write policies, upserts and replacing a period | `mageml-export-data` |
| SQL block configuration and templates | `mageml-sql-blocks` |
| Log-based capture across databases | `mageml-cdc` |
| Move MageML's metadata to PostgreSQL, or change table schemas | `mageml-migrate-database` |
| Run the server's own database for a team | `mageml-run-server` |
| PostGIS geometries | `mageml-geospatial` |

## Profile

```yaml
default:
  POSTGRES_HOST: db.internal
  POSTGRES_PORT: 5432
  POSTGRES_DBNAME: shop
  POSTGRES_SCHEMA: public
  POSTGRES_USER: loader
  POSTGRES_PASSWORD: "{{ mage_secret_var('shop_db_password') }}"
  POSTGRES_CONNECT_TIMEOUT: 10
  POSTGRES_SSLMODE: verify-full         # disable, prefer, require, verify-ca, verify-full
  POSTGRES_SSLROOTCERT: /etc/ssl/shop-ca.pem
```

Through a bastion: `POSTGRES_CONNECTION_METHOD: ssh_tunnel` with `POSTGRES_SSH_HOST`,
`POSTGRES_SSH_PORT`, `POSTGRES_SSH_USERNAME` and `POSTGRES_SSH_PKEY` (a key file path) or
`POSTGRES_SSH_PASSWORD`. Credentials and TLS rules: `mageml-connect-data`.

## Python blocks

```python
with Postgres.with_config(config) as postgres:          # mage_ai.io.postgres.Postgres
    orders = postgres.load('SELECT * FROM shop.orders WHERE day = %(day)s',
                           params={'day': day}, exact_types=True)
    postgres.export(totals, schema_name='analytics', table_name='daily_totals',
                    if_exists='append', unique_conflict_method='UPDATE',
                    unique_constraints=['day'])
```

- **`load()`**: `exact_types=True` builds each column from its PostgreSQL type (nullable
  `Int64`, `Decimal` for numeric, bytes, dates); `polars=True` returns a Polars frame;
  `limit` defaults to 10,000,000 rows.
- **`export()`** writes with `COPY`, in PostgreSQL's binary format when the frame's types
  match the table's (about 1 s for 1M rows, 7 s as text). **`if_exists` defaults to
  `'replace'`**; `'append'` adds rows, `'fail'` stops if the table exists. With
  `unique_conflict_method` (`'UPDATE'` or `'IGNORE'`) and `unique_constraints`, rows go
  through `INSERT ... ON CONFLICT`: an upsert, safe to rerun.
- Other options: `overwrite_types` (`{'amount': 'NUMERIC(12,2)'}`), `drop_table_on_replace`,
  `cascade_on_drop`, `case_sensitive`, `allow_reserved_words`, `auto_clean_name`.

## SQL blocks

`configuration` of the block in `metadata.yaml`:

```yaml
configuration:
  data_provider: postgres
  data_provider_profile: default
  data_provider_schema: analytics
  export_write_policy: replace   # append is the default
```

Upstream outputs are `{{ df_1 }}`, `{{ df_2 }}`, ... in the order they were added; the
run's date is `{{ execution_date }}`. More: `mageml-sql-blocks`.

- **SQL blocks append by default**, and their output is their whole table: a loader left on
  append grows on every run, notebook runs included. Use `replace` unless you mean to
  accumulate.
- `exact_numbers: true` returns `numeric` as `Decimal` instead of float.
- The profile's schema is where tables are written, not the search path: qualify tables in
  queries (`shop.orders`).
- An unquoted `MyTable` is the table `mytable`, as PostgreSQL folds names.

## Rust blocks

```rust
let orders = Postgres::connect()?.query("SELECT * FROM shop.orders")?;
Postgres::connect()?.write(&totals, "analytics.totals", WritePolicy::Replace)?;
```

`numeric` reads exact (`Decimal(38, s)` or exact text), a write is one transaction, and the
same profile and TLS keys apply. More: `mageml-rust-blocks`.

## Sync a table (data integration)

The PostgreSQL source and destination run on the engine (`mage-ml[integrations]`). On 1M
rows the source reads in 1.2 s with 20 MB, the destination writes in 2.5 s with 0.23 GB. Source keys:
`host`, `port`, `database`, `schema`, `username`, `password`; destination adds `table`.
Streams sync `FULL_TABLE`, `INCREMENTAL` (by a bookmark column) or `LOG_BASED` (CDC).
Pipeline setup: `mageml-data-integration`.

**Log-based CDC** needs, on the server:

1. `wal_level = logical` (restart after changing it; on RDS, Aurora, Azure and Cloud SQL, a
   parameter group or server parameter).
2. A user with `REPLICATION`: `ALTER ROLE loader WITH REPLICATION;`
3. A slot and a publication, unique per pipeline:
   `SELECT pg_create_logical_replication_slot('orders_slot', 'pgoutput');` and
   `CREATE PUBLICATION orders_pub FOR TABLE shop.orders;`
4. The source's `replication_slot` and `publication_name` naming them.

## Streams

Source (`connector_type: postgres`): reads a publication through a replication slot;
`create_slot: true` creates both. Each change has its columns plus `_mage_operation`
(`insert`, `update`, `delete`), `_mage_schema`, `_mage_table`, `_mage_lsn`,
`_mage_commit_time`. Sink: `connector_type: postgres` with `schema` and `table`; upserts with
`unique_conflict_method: UPDATE` and `unique_constraints`; `rescued_data_column` keeps
values the table refuses instead of failing the batch. More: `mageml-stream-pipeline`.

## MageML's metadata database

```bash
export MAGE_DATABASE_CONNECTION_URL="postgresql+psycopg2://mage:<password>@db:5432/mage?options=-csearch_path%3Dmage&sslmode=verify-full&sslrootcert=/etc/ssl/ca.pem"
```

The server creates and migrates the tables. The role needs `CREATE` on the database for its
schema. It works through PgBouncer in transaction pooling, on PostgreSQL 13 to 18.

## Done when

| Claim | Evidence |
| --- | --- |
| The profile connects, checked | A `SELECT 1` loader passes, with `POSTGRES_SSLMODE: verify-full` outside a private network |
| Loads are exact | With `exact_types=True`, `mage outputs show <project> <pipeline> <block>` lists `numeric` as decimal and integers with NULLs as integers |
| Writes are rerun-safe | The same period run twice leaves the table's count unchanged |
| Names survived | The table's columns are the frame's: none over 63 bytes, none renamed with `_` |
| A slot can't fill the disk | For each slot, `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots` shows a small lag, and unused slots are dropped |
| Queries take parameters | No value is formatted into SQL text; `params=` carries them |

## Gotchas

- **A replication slot keeps WAL until it is read.** A slot of a pipeline that stopped
  fills the server's disk. Drop slots you no longer use:
  `SELECT pg_drop_replication_slot('orders_slot');`
- **Deletes carry only key columns** unless the table has `REPLICA IDENTITY FULL`.
  `TRUNCATE` is not replicated.
- **A stream transformer slower than `wal_sender_timeout`** (60 s by default) loses the
  replication connection; the pipeline resumes from its saved position, so keep per-batch
  work short.
- **Column names over 63 bytes are cut** by PostgreSQL; two names that become the same after
  cutting or lowercasing stop a sync. Rename upstream.
- **A type change upstream** that the table can't hold exactly (decimals into an integer
  column) stops the sync with the `ALTER TABLE` to run.
- **`export()` renames reserved words.** Without `allow_reserved_words=True`, columns on a
  list of SQL reserved words (`day`, `date`, `name`, `text`, ...) get a leading underscore:
  `day` becomes `_day`. SQL blocks' upstream tables keep the names. Pass it unless the
  tables already have the underscored names.
- Pass values to queries as parameters (`params=`), never by formatting them into the SQL
  string.
