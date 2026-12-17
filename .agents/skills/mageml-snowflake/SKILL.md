---
name: mageml-snowflake
description: Uses Snowflake from SQL and Python blocks, with key-pair sign-in, upstream tables, exports and upserts. Use when a pipeline reads or writes Snowflake, a Snowflake SQL block reads Python output, or a load costs too much.
---

# Snowflake in MageML

Guide: [Snowflake](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/Snowflake.md).
MageML's tests have no Snowflake server; check each step on your account.

## Use another skill when

| The task | Skill |
| --- | --- |
| Profiles and secrets for any database | `mageml-connect-data` |
| Write policies and upserts | `mageml-export-data` |
| SQL block configuration | `mageml-sql-blocks` |
| dbt on Snowflake | `mageml-dbt` |
| Sync other systems into Snowflake | `mageml-data-integration` |
| Types and time zones | `mageml-data-types` |

## Connect

```yaml
# io_config.yaml
default:
  SNOWFLAKE_ACCOUNT: acme-xy12345
  SNOWFLAKE_USER: PIPELINES
  SNOWFLAKE_PRIVATE_KEY_PATH: /secrets/snowflake_key.p8
  SNOWFLAKE_PRIVATE_KEY_PASSPHRASE: "{{ mage_secret_var('snowflake_key_passphrase') }}"
  SNOWFLAKE_ROLE: TRANSFORMER
  SNOWFLAKE_DEFAULT_WH: TRANSFORM_WH
  SNOWFLAKE_DEFAULT_DB: ANALYTICS
  SNOWFLAKE_DEFAULT_SCHEMA: STAGING
  SNOWFLAKE_TIMEOUT: 600
```

Prefer a key pair to a password for service users; set `SNOWFLAKE_ROLE` to a role with only
what the pipeline needs.

## SQL blocks

`data_provider: snowflake` with the profile (`mageml-sql-blocks`). An upstream block's output
is `{{ df_1 }}`, named `"DATABASE"."SCHEMA"."TABLE"` in capitals:

- A Python or R block's output is first written to a table in the block's database and
  schema, replacing the last run's. An empty frame is not written: the query then reads the
  table an earlier run left, or fails when there is none.
- An upstream Snowflake SQL block's table is read as it is when both profiles share account,
  warehouse and database; otherwise it is copied.

## Python

```python
with Snowflake.with_config(config) as loader:
    loader.export(df, 'DAILY_SALES', database='ANALYTICS', schema='MARTS',
                  if_exists='append',
                  unique_constraints=['DAY', 'STORE_ID'], unique_conflict_method='UPDATE')
```

Exports go through the connector's `write_pandas` (staged files, then `COPY`); upserts merge
on the unique columns. `overwrite_types` sets column types of a new table.

## Cost and speed

- **Do the work in Snowflake**: SQL blocks over upstream tables move no data out.
- **The warehouse runs while blocks query**: size it for the pipeline and let it suspend
  (`AUTO_SUSPEND`); one warehouse per workload keeps costs readable.
- **Small, frequent exports** each pay a staged load; batch them.

## Done when

| Claim | Evidence |
| --- | --- |
| The profile connects | A `SELECT CURRENT_VERSION()` loader passes, signed in with a key pair, not a password in a file |
| The work stays in Snowflake | Transformations are SQL blocks over upstream tables; no block loads a large table to filter it |
| Writes are rerun-safe | The same period run twice leaves the table's count unchanged |
| A replace lost nothing needed | Grants and comments of a table written with `replace` are still there (`SHOW GRANTS ON TABLE <table>`) |
| Names are as expected | Queries use the upper-case names Snowflake stored, or the columns were quoted on purpose |
| It was checked on your account | Each step ran against your Snowflake account: MageML's tests have no Snowflake server |

## Gotchas

- **`if_exists='replace'` keeps the table** since 0.9.4: the rows are swapped in one
  transaction through a temporary table, so grants, comments and views stay. Before 0.9.4 it
  dropped and recreated the table; `drop_table_on_replace=True` still does that.
- **Names are upper case** unless quoted; a pandas column `day` becomes `DAY`.
- **An empty upstream frame** leaves the last run's table in place for the SQL block (above).
- **Time zones**: `TIMESTAMP_NTZ` has none; write UTC and say so (`mageml-data-types`).
