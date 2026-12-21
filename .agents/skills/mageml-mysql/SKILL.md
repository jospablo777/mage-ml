---
name: mageml-mysql
description: Uses MySQL and MariaDB in every block language, with TLS, exact loads, upserts and binlog change capture. Use when a pipeline reads or writes MySQL, syncs it with CDC, or a MySQL connection or type misbehaves.
---

# MySQL and MariaDB in MageML

Guide: [MySQL](https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/databases/MySQL.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Profiles, secrets and TLS for any database | `mageml-connect-data` |
| Write policies and upserts | `mageml-export-data` |
| Log-based capture across databases | `mageml-cdc` |
| Sync MySQL tables into a destination | `mageml-data-integration` |
| Types that change between MySQL and frames | `mageml-data-types` |
| A ClickHouse mirror of MySQL | `mageml-clickhouse` |

## Connect

```yaml
# io_config.yaml
default:
  MYSQL_HOST: db.internal
  MYSQL_PORT: 3306
  MYSQL_DATABASE: shop
  MYSQL_USER: pipelines
  MYSQL_PASSWORD: "{{ mage_secret_var('mysql_password') }}"
  MYSQL_SSL_MODE: VERIFY_IDENTITY     # PREFERRED (default), DISABLED, REQUIRED, VERIFY_IDENTITY
  MYSQL_SSL_CA: /etc/ssl/mysql-ca.pem
```

- `VERIFY_CA` is refused: the clients also trust public authorities, so without the host
  check any publicly trusted certificate would pass. Use `VERIFY_IDENTITY`.
- No SSH tunnel option in MageML's MySQL client.

## Read and write by language

| Language | Read | Write |
| --- | --- | --- |
| SQL block | `data_provider: mysql`, `data_provider_profile` | The block's table with `export_write_policy` (`mageml-sql-blocks`) |
| Python | `MySQL.with_config(config).load(query, exact_types=True)` or `polars=True` | `.export(df, ..., if_exists=..., unique_constraints=[...], unique_conflict_method='UPDATE')` |
| R | `read_sql(..., database = "mysql")` | `write_table(df, "orders", database = "mysql", if_exists = "append")` |
| Rust | `mage::mysql` (feature `mysql`) | Its `.write(...)`, one transaction for the rows |

- **Exact loads**: `exact_types=True` keeps integers with NULLs, exact DECIMAL and UTC
  TIMESTAMPs; `polars=True` the same as Polars. They read through MageML's Rust client
  (about 3.5 times as fast); the default `load` reads the same way and returns what pandas
  `read_sql` would. `MAGE_MYSQL_NATIVE_LOADS=off` goes back to mysql-connector.
- **Upserts** are `ON DUPLICATE KEY UPDATE` on a unique index (`mageml-export-data`).
- **DDL commits on its own** in MySQL: a `CREATE` or `DROP` before inserts isn't rolled
  back with them. Create tables before the first run.

## Change capture (binary log)

For syncs and streams that follow changes (`mageml-cdc`):

- Server: `binlog_format=ROW`, `binlog_row_image=FULL` (MySQL 8 defaults) and
  `binlog_row_metadata=FULL`.
- User: `REPLICATION SLAVE` and `REPLICATION CLIENT` privileges.
- Keep the binary log longer than the longest pause (`binlog_expire_logs_seconds`): a
  bookmark whose file was purged stops the sync; delete the stream's state to read again.
- `TIMESTAMP` with a named session time zone stops it (offsets change through the year):
  use `UTC` or a fixed offset.
- The source reads by file and offset: after a failover to another server, delete the
  stream's state.

## Done when

| Claim | Evidence |
| --- | --- |
| The profile connects, checked | A `SELECT 1` loader passes with `MYSQL_SSL_MODE: VERIFY_IDENTITY` outside a private network |
| Loads are exact | With `exact_types=True`, DECIMAL columns are decimals and integers with NULLs are integers |
| Upserts have their index | The table has a unique index on the key, and the same rows written twice leave one row per key |
| Change capture is ready | `SHOW VARIABLES LIKE 'binlog%'` shows `ROW` and `FULL`, and the user has `REPLICATION SLAVE` and `REPLICATION CLIENT` |
| A pause won't lose the log | `binlog_expire_logs_seconds` is longer than the longest expected pause |

## Gotchas

- **Character sets** other than utf8mb4, utf8mb3, ascii, latin1 and binary stop log-based
  reads; use utf8mb4.
- **`binlog_row_value_options=PARTIAL_JSON`** writes partial JSON updates the source can't
  apply.
- **MariaDB** works with the same profile keys; check its replication settings against the
  same list.
- **`bigint unsigned` into PostgreSQL**: a sync makes it `numeric(20,0)` in a new table, as
  its values pass `bigint`. A table made as `bigint` before 0.9.9 fails on values past
  9223372036854775807; change the column to `numeric(20,0)`.
