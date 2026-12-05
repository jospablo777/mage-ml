# Amazon S3

![aws_s3_logo](https://github.com/mage-ai/mage-ai/assets/78053898/a44c1c95-5aff-4fa4-8653-8939ccf12d09)

<br/>

## Configuration

To set up the Amazon S3 source, provide the following configuration parameters:

| Key                    | Description                                                                                                                                     | Sample Value                          | Required |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- | -------- |
| `aws_access_key_id`     | AWS access key ID.                                                                                                                              | `abc123`                              |          |
| `aws_secret_access_key` | AWS secret access key.                                                                                                                          | `xyz456`                              |          |
| `aws_region`            | Region where the S3 bucket is located. Default `us-west-2`.                                                                                     | `us-west-2`                           |          |
| `role_arn`              | ARN of an IAM role to assume, when no keys are given.                                                                                           | `arn:aws:iam::111111:role/example-role`|          |
| `bucket`                | Name of the bucket to read.                                                                                                                     | `user_generated_content`             | ✅        |
| `file_type`             | `csv` or `parquet` reads every object as that type; otherwise (`infer`) the type is taken from the key (`.csv`, `.parquet`).                  | `infer`                               |          |
| `prefix`                | Start of the keys to read, as text (not only folders): `users/ds/2022` matches `users/ds/20221225/a.csv`. Empty or missing reads the bucket.   | `users/ds/20221225`                  |          |
| `search_pattern`        | Regular expression searched in each key under the prefix.                                                                                       | `\.csv$`                             |          |
| `table_configs`         | Several streams: each entry has `prefix`, `search_pattern` (may be null) and `table_name`, the stream's name.                                  | `[{"prefix": "users/", "search_pattern": "\\.csv$", "table_name": "users"}]` |          |
| `aws_endpoint`          | An S3-compatible endpoint, such as MinIO's.                                                                                                     | `http://127.0.0.1:9000`              |          |

Without keys or a role, the credentials come from the environment, as the AWS tools find
them.

<br/>

### A tap-s3-csv config

From 0.7.0 the source also reads singer-io tap-s3-csv's names; a MageML name given as well
wins:

| tap-s3-csv | Read as |
| --- | --- |
| `account_id` with `role_name` | the `role_arn` `arn:aws:iam::<account_id>:role/<role_name>` |
| `external_id` | the external id sent with the role's AssumeRole, for a trust policy that asks for one |
| `region_name` | `aws_region` |
| `request_timeout` | the seconds a request may take |

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). It writes the catalog, records and state that MageML's Python program wrote,
which it replaced.

- A stream reads the non-empty objects whose key starts with the prefix and contains a
  match of `search_pattern`, in key order. Without `table_configs` the stream is named after
  the folders of its first object (`lake/orders/2024/a.csv` gives `lake_orders_2024`).
  Every object under the prefix belongs to that one stream, whatever
  `single_stream_in_prefix` says: the Python program read the setting and did nothing
  with it. Use `table_configs` for one stream per folder.
- Discovery types the columns from the first object; objects with other columns give
  nulls for the missing ones and leave out the extra ones. Every stream has
  `_s3_last_modified`, the time its object was written (`2026-01-02 03:04:05.000000`, UTC).
- CSV: the first line holds the names. Each column is typed from all its values: integers
  (`-?[0-9]+`, any size), numbers (`1.5`, `1e3`, `.5`, `inf`, `NaN`), booleans (`true` or
  `false` in any case), or text for anything else or a mix. A value is typed without its
  quotes; an empty value is null and `""` is empty text. A blank line is a row of nulls.
  Text that is not UTF-8 is decoded from the encoding it looks like.
- Parquet: discovery reads the footer only. Integers, numbers and booleans keep their type;
  lists are arrays and structs and maps objects; the rest is text: dates and times in ISO
  8601, date-times with their zone's offset, decimals exact, bytes as text (or `\x` and
  hex when they are not UTF-8).
- `FULL_TABLE` reads every object. `INCREMENTAL` with `_s3_last_modified` as the
  replication key reads only the objects written after the bookmark, and writes a STATE line
  after each record, so the next run starts after the last object read.
- Memory does not grow with an object's size. Each object downloads to a temporary file
  (the next one downloads while it is read). Parquet is read 8,192 rows at a time, CSV in
  two passes: the columns' types, then the rows. A 128 MB object syncs in under 80 MB.
  The temporary files go to `TMPDIR` and are deleted after each object.

The [S3 files tutorial](../../guides/s3-files-incremental.md) loads new files into PostgreSQL.
