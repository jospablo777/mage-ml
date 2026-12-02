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

On S3, delta-rs commits with S3's conditional writes, so no lock table is needed; MinIO and
other stores that support `If-None-Match` work the same way.

## Messages

Each message is a JSON object, or `{"data": {...}, "metadata": {...}}` with the object in
`data`. Fields the table does not have are left out and columns a message does not have
are null. A list or an object in a text column is written as its JSON text. Timestamps are
ISO 8601 text.

## Try it locally

```bash
uv pip install "mage-ml[streaming]"
```

Set `table` to a folder, such as `/tmp/lake/events`, and `create_table: true`. Read it back
with `deltalake.DeltaTable("/tmp/lake/events").to_pandas()`.
