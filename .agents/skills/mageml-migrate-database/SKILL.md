---
name: mageml-migrate-database
description: Changes table schemas without breaking pipelines, and moves data or MageML's metadata between databases. Use when altering a table pipelines read or write, moving tables to another database, or leaving SQLite.
---

# Change schemas and move databases

## Use another skill when

| The task | Skill |
| --- | --- |
| Upgrade MageML or a library | `mageml-migrate` |
| Copy tables between systems on a schedule | `mageml-data-integration` |
| Back up before moving anything | `mageml-backup-and-restore` |
| Contracts that catch breaking changes | `mageml-data-quality` |
| Write to the changed table | `mageml-export-data` |
| Types that differ between the two databases | `mageml-data-types` |

## Change a table that pipelines use: expand, backfill, contract

Never rename or drop in one step what readers use. Three steps, each deployed and checked:

1. **Expand**: add the new column or table beside the old one; writers fill both.
2. **Backfill**: fill the new column for history (a backfill run, `mageml-backfills-and-partitions`),
   then move readers to it.
3. **Contract**: once nothing reads the old column (search the project and dashboards), drop it.

Run the DDL from a reviewed place: a SQL block or a migration file in Git, not by hand on
production. A data contract on the table catches what readers depend on:

```bash
mage contract-compat <project> orders --base origin/main   # exit 1 on a breaking change without a major version
```

## Move data between databases

| Need | Use |
| --- | --- |
| Copy tables once or keep them in step | An integration pipeline (full, incremental or log-based) (`mageml-data-integration`, `mageml-cdc`) |
| From the UI, PostgreSQL or MySQL into PostgreSQL or ClickHouse | The **Ingestion** page |
| A transformed copy | A batch pipeline: load, transform, export (`mageml-export-data`) |

Prove the copy: row counts per table and period, and checksums or sums of key columns on
both sides (`mageml-data-correctness`). Types change between engines: check decimals, time
zones and text lengths (`mageml-data-types`).

## MageML's own metadata database

MageML creates and migrates its tables at start, on SQLite, PostgreSQL (13 to 18) and SQL
Server; point it with `MAGE_DATABASE_CONNECTION_URL` (`mageml-run-server`).

Leaving SQLite (since 0.9.4):

1. Back up the SQLite file and the secrets key (`mageml-backup-and-restore`), and stop the
   server and the scheduler: writes during the copy are not copied.
2. Create an empty PostgreSQL database, then copy into it:

   ```bash
   mage db copy <project> --to "postgresql+psycopg2://mage:<password>@db:5432/mage"
   ```

   It migrates the target, copies every table with its ids (runs, triggers, users, roles,
   secrets as they are), sets PostgreSQL's sequences past them, and compares the row
   counts; it refuses a target that has rows.
3. Set `MAGE_DATABASE_CONNECTION_URL` to the new database and start the server. Secrets stay
   readable: their key is in the data folder, which does not change.
4. Keep the SQLite file until the new database has run for a while.

## Done when

| Claim | Evidence |
| --- | --- |
| No reader broke | Each step (expand, backfill, contract) left every pipeline that reads the table passing |
| Breaking changes were declared | `mage contract-compat <project> <contract> --base origin/main` exits 0, or the major version was raised |
| The backfill is complete | A count shows no row with the new column unset before the old one is removed |
| Moved data is equal | Counts and totals per table match between the old and the new database |
| The old is kept until proven | The old column, table or database stays until the new one ran in production for a period |

## Gotchas

- **`if_exists='replace'` is not a migration**: it can drop the table (R, Rust, Snowflake)
  and lose grants (`mageml-export-data`).
- **A new NOT NULL column** fails writers that don't fill it: add it nullable, backfill, then
  constrain.
- **Long DDL locks tables** in PostgreSQL and MySQL: run it when writers pause, or with the
  database's online options.
