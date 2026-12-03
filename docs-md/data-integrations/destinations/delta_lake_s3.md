# Delta Lake (S3)

*How to configure Delta Lake on AWS S3 as a destination in MageML to write data to a Delta table using S3 URIs.*

## Configuration Parameters

To use **Delta Lake on AWS S3** as a destination in MageML, provide the following parameters:

| Key                   | Description                                                                                                                                                       | Example Value                         | Required |
|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------|----------|
| `aws_access_key_id`    | Your AWS access key ID. Required to authenticate with S3.                                                                                                         | `AKIAIOSFODNN7EXAMPLE`                | ✅        |
| `aws_secret_access_key`| Your AWS secret access key. Used for writing to the S3 bucket.                                                                                                    | `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY` | ✅        |
| `aws_region`           | AWS region where your S3 bucket is located.                                                                                                                       | `us-west-2` *(default)*              | ✅        |
| `bucket`               | Name of the S3 bucket where the Delta table is stored.                                                                                                            | `mage-spark-data`                    | ✅        |
| `table`                | Logical name of the Delta table that MageML writes to.                                                                                                            | `dim_profiles_v1`                    | ✅        |
| `mode`                 | `append` (the default) adds the rows. `overwrite` replaces the table with the sync's rows: the stream's first batch replaces it and later batches of the same sync append, or with partition keys each partition the sync writes is replaced. | `append` or `overwrite`    |          |
| `object_key_path`      | Path inside the S3 bucket where the Delta table is written. Exclude `s3://`, bucket name, and table name from this path.                                         | `users/ds/20250708`                  | ✅        |
| `aws_endpoint`         | An S3-compatible store's address, such as MinIO's. `http://` addresses are allowed.                                                                              | `http://127.0.0.1:9000`              |          |

The table is at `s3://<bucket>/<object_key_path>/<table>`.

---

## Columns

Each column takes the type of its stream schema: `integer` is a long, `number` a double,
`boolean` a boolean, and every other type text (objects and arrays as their JSON). A value
of another type fails the batch, such as a number with a fraction in an integer column
when the column type check is off. A stream's partition keys are the table's partition
columns.

A later sync can add columns: they are added after the table's own, and on a partitioned
table after the partition columns. Values are cast to the types the table already has
(the text `'7'` into a long column is 7); a number with a fraction into a long column is
refused.

A table location without a Delta log (`_delta_log`) is emptied before the first write, so
files a failed earlier write left there are not read with the new table.

## The Rust destination

With the stream engine installed (`uv pip install "mage-ml[services]"`), MageML writes the
table with the engine's Rust program instead of the Python one: the same columns, types and
rows. Measured on 1M records into MinIO (Apple silicon):

| | Python | Rust |
| --- | --- | --- |
| 1M records | 11.7 s, 1.6 GB | 2.9 s, 410 MB |
| 10 records | 0.67 s, 186 MB | 0.30 s, 38 MB |

- Each batch is one commit: with `overwrite` and partition keys, the replaced partitions
  and the new rows land together, where the Python program made two commits.
- A batch that fails after its commit landed (a lost reply) and is tried again is not
  written twice: each commit carries an application transaction,
  `mageml.singer.<stream>`, whose version names the run and the batch.
- Storage that does not answer is tried again after 1, 2, 4, 8 and 16 seconds
  (`MAGE_SINGER_RETRIES`, `MAGE_SINGER_RETRY_SECONDS`).

`MAGE_SINGER_RUNTIME` chooses: `auto` (the default), `rust` or `python`. The [Rust Delta Lake

---

## Related Resources

- [Delta Lake Python API (`delta-rs`)](https://delta-io.github.io/delta-rs/python/usage.html)
- [Delta Lake Overview](https://delta.io/)
- [Working with S3 Buckets](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingBucket.html)
