---
name: mageml-data-modeling
description: Shapes tables for analysis with a grain, facts, dimensions, keys and history. Use when designing the tables a pipeline writes, keeping a dimension's history, choosing wide tables or joins, or naming tables and columns.
---

# Model the tables a pipeline writes

## Use another skill when

| The task | Skill |
| --- | --- |
| Write the transformations that build the tables | `mageml-transform-data` |
| Write the tables to their destination, safe to rerun | `mageml-export-data` |
| dbt models and snapshots | `mageml-dbt` |
| Change a table's columns without breaking readers | `mageml-migrate-database` |
| Files as the storage layer (Parquet, Delta, Iceberg) | `mageml-data-lake` |
| Tables for training and features | `mageml-design-ml-system`, `mageml-feature-store` |
| Name the tables people rely on, with owners | `mageml-datasets` |

## Start from the grain

Write one sentence per table before any code: **one row per what**. "One row per order",
"one row per customer version", "one row per store and day". Every column must be true at
that grain; a column that isn't (a customer's total spend on an order row) belongs in
another table.

| Table | Holds | Example in the retail data (`mage examples retail`) |
| --- | --- | --- |
| Fact | Events or measurements at a grain, with keys and numbers | `fct_orders`: one row per order, `amount_usd`, `units` |
| Dimension | The things facts refer to, with their attributes | `dim_customer`: one row per customer (or per version) |
| Aggregate | A fact rolled up to a coarser grain | `agg_daily_revenue`: one row per day and region |
| Wide table | A fact with its dimensions' columns joined in | `orders_wide` for a dashboard |

## Keys

- **Natural key**: the source's id (`customer_id`). Use it while the source keeps it stable
  and unique.
- **Surrogate key**: an id the model makes, needed when one natural key has several rows
  (a dimension with history) or several sources share ids. In a database, a sequence or
  identity column; in files, a hash of the natural key and the version start, so reruns
  give the same key.
- State the key in the block's contract (`unique: [order_id]`) so a duplicate fails the run
  (`mageml-data-quality`).

## A fact table, checked at its grain

```python
import polars as pl

RATES_TO_USD = {'USD': 1.0, 'EUR': 1.08, 'CRC': 0.0019}


@transformer
def fct_orders(*args, **kwargs):
    """One row per order: exact duplicates dropped, amounts in USD."""
    return (
        pl.scan_parquet('data/shop/orders.parquet')
        .unique(maintain_order=True)
        .with_columns(
            amount_usd=(pl.col('amount') * pl.col('currency').replace_strict(RATES_TO_USD))
            .round(2),
        )
        .select('order_id', 'customer_id', 'ordered_at', 'status', 'units', 'amount_usd')
        .sort('order_id')
        .collect()
    )


@test
def test_one_row_per_order(output, *args):
    assert output['order_id'].is_duplicated().sum() == 0, 'order_id repeats'


@test
def test_every_order_has_a_customer(output, *args):
    assert output['customer_id'].null_count() == 0, 'orders without a customer'
```

Keep numbers that add (amounts, units) in facts; derive ratios and averages in the query
that reads them, so they are computed from sums at the reader's grain.

## Dimension history

| Need | Type | How in MageML |
| --- | --- | --- |
| Only the current value | 1: overwrite | Upsert on the natural key with `unique_conflict_method='UPDATE'` (`mageml-export-data`) |
| Every past value, with dates | 2: versions | The SQL below, or dbt snapshots (`mageml-dbt`) |
| The value at load time on the fact | Copy it onto the fact | A column on the fact, set when the fact is written |

Type 2 in a raw SQL block (`use_raw_sql: true`, `mageml-sql-blocks`), tested on PostgreSQL
and DuckDB. An upstream block fills `shop.staging_customers` with the current source rows:

```sql
UPDATE shop.dim_customer AS d
SET valid_to = '{{ execution_date }}', is_current = false
FROM shop.staging_customers AS s
WHERE d.customer_id = s.customer_id
  AND d.is_current
  AND (d.region, d.segment) IS DISTINCT FROM (s.region, s.segment);

INSERT INTO shop.dim_customer
  (customer_key, customer_id, region, segment, valid_from, valid_to, is_current)
SELECT nextval('shop.customer_key_seq'), s.customer_id, s.region, s.segment,
       '{{ execution_date }}', NULL, true
FROM shop.staging_customers AS s
LEFT JOIN shop.dim_customer AS d
  ON d.customer_id = s.customer_id AND d.is_current
WHERE d.customer_id IS NULL;
```

- The update closes the versions that changed; the insert adds new customers and the new
  versions. A rerun with the same source adds nothing.
- `IS DISTINCT FROM` counts a change from or to NULL; `<>` misses it.
- **One transaction**: a raw PostgreSQL block commits its statements together at the end.
  DuckDB commits each statement: put `BEGIN;` before and `COMMIT;` after.
- PostgreSQL can enforce one current version:
  `CREATE UNIQUE INDEX ON shop.dim_customer (customer_id) WHERE is_current;`.
- Deleted source rows stay current: close them with a third statement if the source sends
  full snapshots.

Facts join a type 2 dimension by the version valid at the event:

```sql
SELECT f.order_id, f.amount_usd, d.region
FROM shop.fct_orders AS f
JOIN shop.dim_customer AS d
  ON d.customer_id = f.customer_id
 AND f.ordered_at >= d.valid_from
 AND (f.ordered_at < d.valid_to OR d.valid_to IS NULL);
```

Or store `customer_key` on the fact when it is loaded, and join on it.

## Wide tables or joins

- **Wide tables** suit columnar engines (DuckDB, ClickHouse, Snowflake, BigQuery, Parquet)
  and dashboards: no joins at read time. They copy dimension values, so a change in a
  dimension means rebuilding the affected rows.
- **Facts and dimensions** suit dimensions that change, are shared by several facts, or are
  large. Build wide tables from them as a last step when readers need one.

## Naming

- Prefixes say the kind: `stg_` (source as loaded), `fct_`, `dim_`, `agg_`.
- Units and time in names: `amount_usd`, `duration_ms`, `ordered_at` (a UTC timestamp),
  `signed_up_on` (a date) (`mageml-data-correctness`).
- Booleans read as questions: `is_current`, `has_discount`.
- One spelling per idea across tables: `customer_id` everywhere, never `cust_id` in one.

## Done when

| Claim | Evidence |
| --- | --- |
| Each table's grain is one sentence | "One row per ..." is in the block's docstring and the pipeline's README |
| The grain holds in the data | A `@test` or a contract's `unique:` on the key passes |
| Facts keep their totals | A `@test` compares a sum (revenue, quantity) with the source's |
| History is kept where it was asked for | For a type 2 dimension, a changed attribute gives a closed version and a new current one, and exactly one row per key is current |
| Names tell kind, unit and time | Tables use the prefixes, amounts name their unit, timestamps end in `_at` |

## Gotchas

- **Joins that multiply rows**: a dimension with two rows for one key doubles the facts.
  Join with `validate='m:1'` in Polars, or check the count before and after.
- **Late dimension rows**: a fact can arrive before its customer. Keep it with an
  "unknown" member (`customer_key = -1`) instead of dropping it in an inner join, and
  fix it on the next load.
- **Type 2 backfills run in date order**: an older period loaded after a newer one closes
  the wrong versions. Run them one at a time, oldest first (`mageml-backfills-and-partitions`).
- **Averages of averages** are wrong across groups of different sizes: store sums and
  counts, divide at the end.
- Patterns around models (incremental loads, deduplication, change capture) are in
  `mageml-data-engineering-patterns` and `mageml-transform-data`.
