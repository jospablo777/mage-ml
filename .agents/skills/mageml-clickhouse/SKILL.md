---
name: mageml-clickhouse
description: Uses ClickHouse from SQL, Python, R and Rust blocks, as a sync source, destination and change-capture mirror. Use when a pipeline reads or writes ClickHouse, a table needs the right engine, or a mirror must follow a database.
---

# ClickHouse in MageML

Guide: [ClickHouse](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/ClickHouse.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Profiles and secrets for any database | `mageml-connect-data` |
| Rerun-safe writes in general | `mageml-export-data` |
| Capture changes from PostgreSQL or MySQL | `mageml-cdc` |
| A stream into ClickHouse | `mageml-stream-pipeline` |
| Sync other systems into ClickHouse | `mageml-data-integration` |
| Types that change between ClickHouse and frames | `mageml-data-types` |

## Connect

```yaml
# io_config.yaml
default:
  CLICKHOUSE_HOST: clickhouse.internal
  CLICKHOUSE_PORT: 8123            # the HTTP port
  CLICKHOUSE_INTERFACE: https      # http or https
  CLICKHOUSE_USERNAME: pipelines
  CLICKHOUSE_PASSWORD: "{{ mage_secret_var('clickhouse_password') }}"
  CLICKHOUSE_DATABASE: analytics
```

The same keys serve Python, SQL blocks and Rust's `mage::clickhouse`.

## Tables: create them yourself

MageML's exporters create a missing table as `ENGINE = MergeTree ORDER BY tuple()` with
types inferred from the frame. That works, but ClickHouse's speed comes from the engine and
the sort key. Create lasting tables first:

```sql
CREATE TABLE analytics.daily_sales
(
    day Date,
    store_id UInt32,
    revenue Decimal(18, 2),
    updated_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (day, store_id);
```

`ReplacingMergeTree` keeps the latest row per sort key, merged in the background: reruns
and upserts then converge (query with `FINAL` when you need the merged view now).

## By language

| Language | Read | Write |
| --- | --- | --- |
| SQL block | `data_provider: clickhouse` | The block's table |
| Python | `ClickHouse.with_config(config).load(query)` | `.export(df, ..., if_exists=..., overwrite_types={...})` |
| R | `mageml::read_sql(sql, database = "clickhouse")`, or `db_connect("clickhouse")` and DBI | `mageml::write_table(df, "t", database = "clickhouse")`: a MergeTree with exact types, replace swapped in atomically (`rv add ClickHouseHTTP`) |
| Rust | `ClickHouse::connect()?.query(sql)?` (feature `clickhouse`), rows in Arrow | `.write(&frame, "table", WritePolicy::Append)?` |

Rust reads integers (UInt64 included), decimals up to 38 digits, `DateTime64` with its zone,
arrays, maps and tuples as they are; UUIDs, IPs, enums and wider integers as exact text.

## Sync ClickHouse out

The **ClickHouse** source of a data integration pipeline reads a database's tables into any
destination, on the engine (`mageml-engine` 0.2.10+): `FULL_TABLE`, or `INCREMENTAL` on a
replication key such as `updated_at`; no `LOG_BASED` (ClickHouse has no change log). Integers
keep every digit, decimals their scale, times come in UTC. Its page:
`docs/data-integrations/sources/clickhouse.mdx`.

## Mirrors from PostgreSQL or MySQL

The **Ingestion** page (and syncs) copy PostgreSQL or MySQL into ClickHouse and follow
every change, a `ReplacingMergeTree` per table, deletes applied, decimals exact
(`mageml-cdc`).

## Done when

| Claim | Evidence |
| --- | --- |
| The profile connects | A `SELECT 1` loader passes |
| The table was created on purpose | Its engine, `ORDER BY` and partition key are in a `CREATE TABLE` you wrote, not inferred |
| A rerun doesn't double | A `ReplacingMergeTree` with a version column, or the partition is replaced; a count with `FINAL` after two runs equals one run's |
| Types are what you expect | `DESCRIBE TABLE` shows the column types, and one decimal and one timestamp read back equal the source's |
| A mirror follows its source | One insert, update and delete in the source appear in the mirror |

## Gotchas

- **The HTTP port, not the native one**: profiles use 8123 (8443 with
  `CLICKHOUSE_INTERFACE: https`); 9000 and 9440 are the native protocol's. A wrong port or
  interface fails with "Nothing answers on" or "answers plain HTTP, not HTTPS".
- **Upserts**: `export(df, 'orders', unique_constraints=['id'], unique_conflict_method='UPDATE')`
  replaces the rows of the frame's keys (IGNORE keeps them); a rerun changes nothing. A
  table it creates is a `ReplacingMergeTree` ordered by the key.
- **`if_exists='replace'` swaps the table at once**: the rows go to a staging table that
  `EXCHANGE TABLES` puts in place, so readers never find the table missing or half filled,
  and a failed replace leaves the table as it was.
- **A created table keeps the frame's time zone** (`DateTime64(6, 'America/Chicago')`); a
  fixed offset such as `-06:00` has no zone name and becomes UTC.
- **`Date` and `DateTime` read as `Date32` and `DateTime64`** in Rust; compare by value.
- **R reads unsigned integers as integers** (`db_connect` sets `convert_uint = FALSE`;
  ClickHouseHTTP's default read a UInt8 of 5 as `TRUE` and a UInt16 as a date). A UInt8
  inside an array still reads as logical, and a UInt64 past 2^53 as an inexact double.
- **Lists and dicts become `Array` and `Map` columns** when none is null (`Array(String)`,
  `Map(String, Int64)`); a column with a null stays JSON text, since arrays and maps cannot be
  Nullable. Create the table yourself for tuples, nested structs or JSON.
- **Mutations** (`ALTER TABLE ... DELETE`) are slow background jobs; replace partitions
  instead for repairs (`mageml-repair-data`).
