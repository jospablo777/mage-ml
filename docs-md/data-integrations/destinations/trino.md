# Trino

*How to configure Trino as a destination in MageML to write pipeline data to Trino-compatible catalogs using supported connectors such as PostgreSQL, Iceberg, Delta Lake, and more.*

![Trino logo](https://trino.io/assets/trino-og.png)

---

## Overview

Use **Trino** as a destination in MageML to write data to a variety of underlying data sources including **PostgreSQL**, **Delta Lake**, **Iceberg**, **S3**, and more, through Trino’s catalog and connector system.

Trino enables federated query and write access across databases, data warehouses, and data lakes, all through a unified SQL engine.

---

## Configuration Parameters

You must provide the following parameters when configuring Trino as a destination:

| Key                          | Description                                                                                                                   | Example Value                | Required |
|-------------------------------|-------------------------------------------------------------------------------------------------------------------------------|-------------------------------|----------|
| `catalog`                     | Trino catalog used to access the target data source (e.g., PostgreSQL, Iceberg, Delta Lake).                                 | `my_prod_pg`                 | ✅        |
| `connector`                   | Trino connector name. Determines how Trino interacts with the catalog's backend.                                             | `postgresql`                 | ✅        |
| `host`                        | Hostname or IP address of the Trino coordinator.                                                                             | `127.0.0.1`                  | ✅        |
| `port`                        | Port where the Trino coordinator is running. Default is `8080`.                                                              | `8080`                       | ✅        |
| `username`                    | Username for authenticating with the Trino coordinator.                                                                      | `admin`                      | ✅        |
| `password`                    | *(Optional)* Password for Trino authentication.                                                                              | `abc123...`                  | ❌        |
| `schema`                      | Schema name where the target table will be created or written to.                                                            | `public`                     | ✅        |
| `table`                       | Name of the destination table to write data into.                                                                            | `dim_users_v1`               | ✅        |
| `query_max_length`            | Maximum character length allowed for Trino SQL query payloads.                                                               | `1000000`                    | ❌        |
| `ssl`                         | Whether to check the server's TLS certificate (with `password`, the connection is https).                                   | `false`                      | ❌        |
| `location`                    | (Delta Lake only) URI location of the target table or storage bucket.                                                       | `s3://my-delta-bucket/`      | ❌        |
| `ignore_location_for_temp_tables` | Prevents Trino from setting `WITH LOCATION` for temp tables. Recommended when using Delta Lake with Glue metastore.       | `false` *(default)*          | ❌        |

---

## Notes on Delta Lake + Glue Integration

When using the **Delta Lake connector** with a **Glue metastore**, tables created with the `WITH LOCATION` property will **not delete underlying data** when dropped.

To avoid residual files when MageML creates temp tables, set:

```yaml
ignore_location_for_temp_tables: true
```

## How the destination writes

The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`; it writes the tables MageML's Python program
wrote, which it replaced.

- The schema (`CREATE SCHEMA IF NOT EXISTS`, unless `skip_schema_creation`) and the table:
  `VARCHAR` text and date-times, `BIGINT`, `DOUBLE`, `BOOLEAN`, and `JSON` objects and
  arrays; in Iceberg and Delta Lake, objects as `VARCHAR` and arrays as `ARRAY<...>`.
  New columns of a stream are added, one `ALTER TABLE` each.
- A `number` property goes into a `DECIMAL` column of a table made beforehand with every
  digit: `1234567890123456.78` stays `1234567890123456.78`. Trino rounds digits past the
  column's scale half up (`0.075` is `0.08` in `DECIMAL(18, 2)`) and refuses a value with
  more integer digits than the column holds. A table the destination makes gets `DOUBLE`
  for `number`; make the table with `DECIMAL` columns first to keep every digit.
- Rows go in `INSERT` statements kept under 90% of `query_max_length`.
- With unique constraints and a conflict method, Iceberg and Delta Lake keep the latest
  record of each key and `MERGE` it from a temporary table (`UPDATE` replaces a row,
  `IGNORE` keeps it); other connectors append.
- `--truncate_table` (before a `FULL_TABLE` sync) runs `DELETE FROM`, or `TRUNCATE TABLE`
  where the connector deletes no rows (memory).

The [PostgreSQL to Trino tutorial](../../guides/postgres-to-trino.md) loads a table.
