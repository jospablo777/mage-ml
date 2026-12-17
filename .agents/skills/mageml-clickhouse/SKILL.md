---
name: mageml-clickhouse
description: Uses ClickHouse from SQL, Python and Rust blocks, as a sync destination and change-capture mirror. Use when a pipeline reads or writes ClickHouse, a table needs the right engine, or a mirror must follow a database.
---

# ClickHouse in MageML

Guide: [ClickHouse](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/ClickHouse.md).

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
| Rust | `ClickHouse::connect()?.query(sql)?` (feature `clickhouse`), rows in Arrow | `.write(&frame, "table", WritePolicy::Append)?` |

Rust reads integers (UInt64 included), decimals up to 38 digits, `DateTime64` with its zone,
arrays, maps and tuples as they are; UUIDs, IPs, enums and wider integers as exact text.

## Mirrors from PostgreSQL or MySQL

The **Ingestion** page (and syncs) copy PostgreSQL or MySQL into ClickHouse and follow
every change, a `ReplacingMergeTree` per table, deletes applied, decimals exact
(`mageml-cdc`).

## Gotchas

- **No upserts through `export()`**: use a `ReplacingMergeTree` and append.
- **`Date` and `DateTime` read as `Date32` and `DateTime64`** in Rust; compare by value.
- **Lists and structs** have no inferred column type: create the table, or cast.
- **Mutations** (`ALTER TABLE ... DELETE`) are slow background jobs; replace partitions
  instead for repairs (`mageml-repair-data`).
