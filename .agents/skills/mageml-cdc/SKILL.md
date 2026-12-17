---
name: mageml-cdc
description: Copies only what changed in a database by reading its change log, in syncs or streams. Use when full reloads are too slow, deletes must propagate, or a table must stay in step.
---

# Change data capture

Reading a database's change log copies inserts, updates and deletes as they happen,
instead of reloading tables. MageML reads it two ways:

| Way | Use when | Skill |
| --- | --- | --- |
| A sync (integration pipeline) with replication method `LOG_BASED` | A destination table should follow the source on a schedule | `mageml-data-integration` |
| A stream with a change source (`postgres`, `mysql`, `mongodb`) | Changes should arrive within seconds, or feed other sinks | `mageml-stream-pipeline` |
| **Ingestion** page | Copy PostgreSQL or MySQL into PostgreSQL or ClickHouse and keep it in step, from the UI | `mageml-guide-ui` |

## Use another skill when

| The task | Skill |
| --- | --- |
| The sync that uses `LOG_BASED` | `mageml-data-integration` |
| The stream that reads changes | `mageml-stream-pipeline` |
| PostgreSQL slots and publications in depth | `mageml-postgres` |
| MySQL and MariaDB binlog settings | `mageml-mysql` |
| A ClickHouse mirror | `mageml-clickhouse` |
| A change stream that lags or stopped | `mageml-operate-stream` |

## What each source needs

| Source | Server settings | Rights and objects |
| --- | --- | --- |
| PostgreSQL | `wal_level=logical` | A publication (`CREATE PUBLICATION mage_pub FOR TABLE ...`) and a logical slot with `pgoutput`; a user with `REPLICATION` (`mageml-postgres`) |
| MySQL, MariaDB | `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL` | `REPLICATION SLAVE`, `REPLICATION CLIENT` (`mageml-mysql`) |
| SQL Server | SQL Server Agent running | `EXEC sys.sp_cdc_enable_db`, then `sys.sp_cdc_enable_table` per table |
| MongoDB | A replica set (one member is enough) | Read on the collection's change stream |
| DynamoDB | A stream on the table, `NEW_AND_OLD_IMAGES` or `NEW_IMAGE` | Read on the stream |

Guides with a run each: PostgreSQL, MySQL, SQL Server, MongoDB and DynamoDB log-based
(`docs-md/guides/*-log-based.md`).

## How it behaves

- **The first sync copies the table, then reads changes** from the position it saved; a sync
  continues from its bookmark, a stream from the position its sinks confirmed.
- **Deletes reach the destination**, which `INCREMENTAL` syncs never see.
- **The log is kept only so long**: PostgreSQL keeps WAL for a slot until it is read (a
  stopped pipeline fills the disk); MySQL purges after `binlog_expire_logs_seconds` (a
  pipeline paused longer must reload); SQL Server cleans up its change tables on a schedule.
- **Development runs** of streams read from their own slot or group copy for PostgreSQL;
  queues have none (`mageml-operate-stream`).

## Check it

Insert, update and delete one row each in the source, run the sync (or watch the stream),
and look for the three changes in the destination. Then compare counts per table
(`mageml-data-correctness`).

## Done when

| Claim | Evidence |
| --- | --- |
| The source is ready | The server settings and rights of the table above are in place, checked with the source's own queries |
| All three kinds of change arrive | One insert, one update and one delete in the source appear in the destination |
| It continues after a stop | Stopped and started again, it reads from its saved position: no gap, no second copy |
| The log won't fill the disk | An alert watches the slot's lag or the log's size, and unused slots are dropped |
| Counts match | Per table, the destination's count equals the source's (`mageml-data-correctness`) |

## Gotchas

- **Drop slots you no longer use**: `SELECT pg_drop_replication_slot('mage_slot');`.
- **A failover** to another MySQL server, or a reset log, invalidates the bookmark: delete
  the stream's state to read the table again.
- **Schema changes** (a new column) reach the destination per the destination's rules; check
  after each migration of the source.
- **Tables without a primary key** can't be updated or deleted by key downstream; give them
  one before capturing.
