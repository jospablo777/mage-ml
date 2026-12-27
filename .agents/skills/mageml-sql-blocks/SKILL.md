---
name: mageml-sql-blocks
description: Writes SQL blocks for PostgreSQL, DuckDB, Snowflake, BigQuery and other databases. Use when writing or fixing a SQL block, choosing its write policy or table, reading upstream outputs in SQL, or picking SQL over Python.
---

# Write MageML SQL blocks

A SQL block is a `.sql` file in its type's folder (`data_loaders/`, `transformers/`,
`data_exporters/`). MageML runs the query in the database the block's configuration names,
stores the result as a table there, and passes that table to the next blocks.

Use SQL when the data is already in the database: the work runs where the data is and only
the result moves. Use Python for APIs, files, models and logic SQL expresses badly.

## Use another skill when

| The task | Skill |
| --- | --- |
| One database's dialect, profile and quirks | `mageml-postgres`, `mageml-duckdb`, `mageml-mysql`, `mageml-snowflake`, `mageml-clickhouse` |
| Which transformation to write (dedup, joins, windows, incremental) | `mageml-transform-data` |
| dbt models | `mageml-dbt` |
| A connection or credentials | `mageml-connect-data` |
| Typed, checked variables before they reach SQL | `mageml-variables` |
| Rules on a SQL block's output | `mageml-data-quality` |

## Configuration

In the pipeline's `metadata.yaml`, under the block:

```yaml
- uuid: daily_revenue
  type: transformer
  language: sql
  upstream_blocks: [load_orders]
  configuration:
    data_provider: postgres          # postgres, mysql, sqlserver, snowflake, bigquery,
                                     # redshift, clickhouse, duckdb, trino, db2, druid
    data_provider_profile: default   # a profile of io_config.yaml
    data_provider_schema: analytics  # where the block's table is written
    data_provider_table: daily_revenue   # optional; otherwise <pipeline>_<block>
    export_write_policy: replace     # append (the default), replace or fail
```

The profile can come from a variable: `data_provider_profile: '{{ variables("DB_PROFILE") }}'`.
Each database's profile keys and quirks: its skill (`mageml-postgres`, `mageml-snowflake`,
`mageml-duckdb`, ...).

## The query

```sql
-- One row per day: revenue and orders, from the orders loaded upstream.
SELECT
    day,
    SUM(amount) AS revenue,
    COUNT(*) AS orders
FROM {{ df_1 }}
WHERE day >= '{{ variables("start_day") }}'
GROUP BY day
```

| Write | Gives |
| --- | --- |
| `{{ df_1 }}`, `{{ df_2 }}`, ... | The upstream blocks' tables, numbered in the order they were added |
| `{{ execution_date }}` | The run's date and time |
| `{{ variables("name") }}` | A pipeline or runtime variable |
| `{{ env_var("NAME") }}` | An environment variable |
| `{{ block_output("block", parse=lambda data, variables: data["key"]) }}` | A value from an upstream block's output |

An upstream Python block's frame is written to a table first, keeping its column names (a
column `MixedCase` is `"MixedCase"`).

## Write policy and the block's table

Without raw SQL, MageML wraps the query and writes its result to the block's table
(`<schema>.<pipeline>_<block>` unless `data_provider_table` names it):

| Policy | Each run |
| --- | --- |
| `append` (default) | Adds the query's rows to the table |
| `replace` | Replaces the table with the query's rows |
| `fail` | Stops if the table exists |

**The block's output is its whole table.** On `append`, the next blocks receive every row
the table has collected, from every run, including runs in the editor. Use `replace` for a
block whose output should be this run's rows; use `append` only for a table meant to grow,
and then make its rows unique (a key, a date) so reruns don't duplicate them.

## Raw SQL

With `use_raw_sql: true` in the configuration, the SQL runs as written: you write the
`CREATE TABLE` and `INSERT`, `UPDATE` or `DELETE`. Statements are separated by `;` (inside
strings, quoted names, `$$` bodies and comments it doesn't split). Use it for DDL, merges and
statements MageML's wrapping can't hold. A raw block that fills a table passes that table's
rows on, up to `limit_in_pipeline_run`.

## Check it

SQL blocks have no `@test`. Check their output in a test of the next Python block, or with a
data contract (`mageml-data-quality`). Run the block alone, then the pipeline:

```bash
mage run <project> <pipeline> --block-uuid <block>
mage run <project> <pipeline>
```

## Done when

| Claim | Evidence |
| --- | --- |
| The block runs | `mage run <project> <pipeline> --block-uuid <block>` passes |
| Its table holds this run's rows | The policy is `replace`, or the table has a key or date that makes appended rows unique; a second run leaves the count unchanged |
| The output is what the next block expects | `mage outputs show <project> <pipeline> <block>` lists the columns and types |
| Variables can't inject SQL | Each variable in the query is typed in the pipeline's `variables` (`mageml-variables`) |
| Something checks the result | A `@test` in the next Python block, or a contract on this block |

## Gotchas

- **Variables are pasted into the SQL text.** `{{ variables("x") }}` from an API trigger can
  inject SQL. Type and check run variables first (`mageml-triggers`, typed variables), and
  quote values as SQL literals.
- **The schema setting is where tables are written, not the search path.** Qualify tables in
  queries (`shop.orders`).
- **`limit` and `limit_in_pipeline_run`** cap the rows shown in the editor and passed on in
  runs; check them before trusting a row count downstream.
- **`mage preview` runs PostgreSQL and DuckDB SQL blocks into a preview schema**, never
  their own tables; raw SQL blocks and other databases don't run in previews.
- **The result reaches a Python block as pandas**, or as Polars when the block's parameter
  has the type hint `pl.DataFrame` or `pl.LazyFrame`.
- `exact_numbers: true` (PostgreSQL, DuckDB) keeps decimals exact instead of floats.
- Templates for incremental loads, deduplication, date spines, running totals and data
  quality reports are in the editor's SQL block templates; they run on PostgreSQL and DuckDB.
