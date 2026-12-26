# Delta Lake

A streaming pipeline can append its messages to a Delta Lake table on S3 and S3-compatible
stores, Google Cloud Storage, Azure, or a folder. In the editor the sink writes with
deltalake (the `streaming` extra); an exported service writes with MageML's engine, on
delta-rs, and can keep each message exactly once from Kafka. See
[stream services](../../../production/stream-services.md#delta-lake) for how services write and commit.

## Config

```yaml
connector_type: delta
table: "s3://lake/events"
storage_options:
  AWS_REGION: "us-east-1"
  AWS_ACCESS_KEY_ID: "{{ env_var('AWS_ACCESS_KEY_ID') }}"
  AWS_SECRET_ACCESS_KEY: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
create_table: true
columns:
  event_time: timestamp
  amount: decimal(10, 2)
partition_by:
  - region
```

| Setting | Meaning |
| --- | --- |
| `table` | Where the table is: `s3://bucket/path`, `gs://bucket/path`, `abfss://container@account.dfs.core.windows.net/path`, or a folder |
| `storage_options` | Credentials and endpoints as delta-rs names them: `AWS_REGION`, `AWS_ENDPOINT_URL`, `AWS_ALLOW_HTTP`, `GOOGLE_SERVICE_ACCOUNT`, `AZURE_STORAGE_ACCOUNT_NAME`, ... |
| `create_table` | Create the table from the first messages when it does not exist |
| `columns` | Types of columns when the table is created: `long`, `int`, `short`, `double`, `float`, `string`, `boolean`, `date`, `timestamp`, `binary`, `decimal(10, 2)` |
| `partition_by` | The new table's partition columns. Delta partitions by a column's values: write the value to partition by (a day, a bucket) as a field of the messages |
| `rescued_data_column` | A text column for the values the table refuses and the fields it does not have, as JSON; see [Rescued data](#rescued-data) |
| `timestamp_unit` | What a number in a time column counts: `s`, `ms`, `us` or `ns` since 1970. The Kafka source's `metadata.time` is in `ms`. Without it, a number in a time column is refused; ISO 8601 text always works |
| `schema_evolution` | `add_columns`: a field the table does not have becomes a column; see [New columns](#new-columns). `none` by default |

On S3, delta-rs commits with S3's conditional writes, so no lock table is needed; MinIO and
other stores that support `If-None-Match` work the same way.

## Messages

Each message is a JSON object, or `{"data": {...}, "metadata": {...}}` with the object in
`data`. Fields the table does not have are left out and columns a message does not have
are null (unless `schema_evolution` or `rescued_data_column` keeps them). A list or an object in a text column
is written as its JSON text. Times are ISO 8601 text, or numbers with `timestamp_unit`.

## Rescued data

With `rescued_data_column: _rescued_data`, a value that does not fit its column (the text
`"12,5"` in a decimal column) and a field the table does not have go into that column as
a JSON object, `{"amount": "12,5", "note": "late"}`, and the row is written with the
value null, instead of the batch failing or the field being left out. Rows with nothing
rescued have null there. A table made by `create_table` gets the column as text; a table
made before needs a string column of that name. What fits is what the table's writer
takes: a batch is checked value by value only when the writer refuses it, so a clean
batch costs nothing more. Query the column to find the rows to fix:

```sql
SELECT * FROM events WHERE _rescued_data IS NOT NULL
```

Rescue runs on the engine (triggered runs, the editor and exported services); the older
Python executor refuses the setting.

## New columns

With `schema_evolution: add_columns`, a field the table does not have becomes a column,
added in a commit of its own before the batch's files, typed as a new table's columns are
(integers `long`, other numbers `double`, booleans, text; `columns` sets a type). Files
written before have the column null. A field whose values in a batch are all null waits
for a value. With both settings, new fields become columns and `rescued_data_column` keeps
the values the columns refuse. Types are not widened: a value that does not fit an existing
column is rescued, or fails the batch without `rescued_data_column`.

## Try it locally

```bash
uv pip install "mage-ml[streaming]"
```

Set `table` to a folder, such as `/tmp/lake/events`, and `create_table: true`. Read it back
with `deltalake.DeltaTable("/tmp/lake/events").to_pandas()`.
