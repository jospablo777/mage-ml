# Destinations beyond one database table

## Object storage

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.s3 import S3
from mage_ai.settings.repo import get_repo_path


@data_exporter
def export_orders(orders, **kwargs):
    """One object per day: a rerun replaces the day's object."""
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    S3.with_config(config).export(
        orders, 'my-bucket', f'orders/day={kwargs["day"]}/orders.parquet',
    )
```

| Store | Python | R | Rust |
| --- | --- | --- | --- |
| S3 and S3-compatible (MinIO, R2) | `S3(...).export(df, bucket, key)` | `write_s3(df, "s3://bucket/key")` | `Storage::connect()?.write_parquet(&frame, "s3://bucket/key")?` |
| IBM Cloud Object Storage | `IBMCloudObjectStorage`, as S3 | `write_s3` with the COS endpoint | `Storage` with `AWS_ENDPOINT` |
| Google Cloud Storage | `GoogleCloudStorage(...).export(df, bucket, key)` | | `"gs://bucket/key"` |
| Azure Blob Storage | `AzureBlobStorage(...).export(df, container, blob_path)` | | `"az://container/key"` |

- One object is written in one upload: readers see the old object or the new one. A
  dataset of many objects is not: write a period's objects under its own prefix, and
  delete the prefix's old objects after the new ones are written.
- The format comes from the key's extension; pass `format=` when it has none.
- Rust `sink_parquet(lazy_frame, path)` streams rows to the object without collecting
  them first: the choice for outputs larger than memory.
- Credentials and endpoints: `mageml-connect-data`; buckets, listing and lifecycle:
  `mageml-object-storage`.

## Delta tables

Delta keeps a transaction log beside the Parquet files, so each write commits whole or not
at all, and readers see one version.

```python
from deltalake import DeltaTable, write_deltalake

uri = 's3://my-bucket/delta/orders'

# Replace one day: a rerun writes the same version of the day.
write_deltalake(uri, orders, mode='overwrite', predicate=f"day = '{day}'", partition_by=['day'])

# Upsert on a key.
(
    DeltaTable(uri)
    .merge(orders, predicate='t.id = s.id', source_alias='s', target_alias='t')
    .when_matched_update_all()
    .when_not_matched_insert_all()
    .execute()
)
```

- `mode='append'` duplicates on rerun, like a table append.
- A new column fails with `SchemaMismatchError` unless `schema_mode='merge'`.
- `predicate` is checked against the rows written: a row outside the day fails the write.
- On S3, two writers at once need a locking provider (`AWS_S3_LOCKING_PROVIDER: dynamodb`
  in `storage_options`); `AWS_S3_ALLOW_UNSAFE_RENAME: 'true'`, as in the template, is safe
  only with one writer.
- The UI's exporter templates (Delta Lake: S3, GCS, Azure) start from `write_deltalake`.
- Delta and Iceberg as stream sinks: `mageml-stream-pipeline`; with Spark:
  `mageml-spark`.

## R: one transaction for delete and append

`write_table()` opens its own connection, so a delete before it is a separate
transaction. For a rerun-safe day in R, use one connection:

```r
#* @data_exporter
export_orders <- function(orders, ...) {
  day <- variable("day")
  connection <- db_connect("postgres")
  on.exit(DBI::dbDisconnect(connection))
  table <- DBI::Id(schema = "analytics", table = "orders")
  DBI::dbWithTransaction(connection, {
    if (DBI::dbExistsTable(connection, table)) {
      DBI::dbExecute(
        connection,
        "DELETE FROM analytics.orders WHERE day = $1",
        params = list(day)
      )
    }
    DBI::dbWriteTable(connection, table, orders, append = TRUE)
  })
}
```

A failed write rolls back the delete. MySQL commits `CREATE` and `DROP` on its own, so
create the table before the first run there.

## Other databases

| Database | Upsert through `export()` | Notes |
| --- | --- | --- |
| PostgreSQL | `ON CONFLICT` | `COPY` for appends; `mageml-postgres` |
| DuckDB | `ON CONFLICT` | One writer per file; `mageml-duckdb` |
| MySQL, MariaDB | `ON DUPLICATE KEY UPDATE` | DDL commits on its own |
| SQL Server | `MERGE` | Rust `write_after` for one transaction |
| Snowflake, BigQuery | `MERGE` | Check the warehouse's cost per load |
| Redshift, ClickHouse, Trino | Not supported | ClickHouse: `ReplacingMergeTree` keeps the last row per key, merged in the background |
