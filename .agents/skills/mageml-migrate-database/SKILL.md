---
name: mageml-migrate-database
description: Changes table schemas without breaking pipelines, and moves data or MageML's metadata between databases. Use when altering a table pipelines read or write, moving tables to another database, or leaving SQLite.
---

# Change schemas and move databases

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

Leaving SQLite: MageML has no command that copies its metadata to PostgreSQL. The tested
path is a fresh start:

1. Back up the SQLite file and the secrets key (`mageml-backup-and-restore`).
2. Make sure triggers live in `triggers.yaml` (`mageml-triggers`), and list the secrets'
   names (`mage secrets list <project>`).
3. Start on PostgreSQL: MageML creates its tables; the scheduler loads `triggers.yaml`.
4. Set the secrets again (`mage secrets set`) and recreate users.
5. Keep the SQLite file for run history.

Copying the tables with an outside tool is untested; try it on copies first.

## Gotchas

- **`if_exists='replace'` is not a migration**: it can drop the table (R, Rust, Snowflake)
  and lose grants (`mageml-export-data`).
- **A new NOT NULL column** fails writers that don't fill it: add it nullable, backfill, then
  constrain.
- **Long DDL locks tables** in PostgreSQL and MySQL: run it when writers pause, or with the
  database's online options.
