# Amazon S3

*How to configure Amazon S3 as a destination in MageML to write data to your S3 bucket in CSV or Parquet format.*

Configure **Amazon S3** as a MageML destination to write data files in CSV or Parquet format directly into your AWS S3 bucket.

---

## Configuration Parameters

The following parameters are required to set up Amazon S3 as a destination:

| Key                    | Description                                                                                                                                             | Example Value                                | Required |
|------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|----------|
| `aws_access_key_id`    | Your AWS access key ID.                                                                                                                                  | `AKIA...`                                    | ✅        |
| `aws_secret_access_key`| Your AWS secret access key.                                                                                                                              | `xyz456...`                                  | ✅        |
| `aws_region`           | AWS region where your S3 bucket is located.                                                                                                              | `us-west-2`                                  | ✅        |
| `role_arn`             | (Optional) ARN of an IAM role to assume for access. Useful for temporary or cross-account access.                                                       | `arn:aws:iam::111111:role/example-role`      | ❌        |
| `bucket`               | The name of the S3 bucket where data will be written.                                                                                                    | `user_generated_content`                     | ✅        |
| `file_type`            | The file format to use when writing to S3. Supported values: `csv`, `parquet`.                                                                          | `parquet`                                    | ✅        |
| `object_key_path`      | The S3 object key prefix (path) to write files under. Do **not** include `s3://`, the bucket name, or table name in this path.                          | `users/ds/20221225`                          | ✅        |
| `column_header_format` | (Optional) Format for column headers. Will be applied before writing to S3. Options: `upper`, `lower`, or `null` (no formatting).                       | `lower`                                      | ❌        |
| `date_partition_format`| (Optional) Format for date-based partitioning in file paths. If null, partitioning is skipped. Examples: `%Y%m%d`, `%Y%m%dT%H`.                         | `%Y%m%d`                                     | ❌        |
| `aws_endpoint`         | (Optional) Custom endpoint URL for non-AWS S3-compatible services (e.g., MinIO).                                                                        | `https://play.min.io`                        | ❌        |
| `exact_numbers`        | (Optional) Write exact columns (`format: decimal`) with every digit: Parquet decimals, CSV digits. `false` writes them as doubles, as before 0.9.4.     | `true`                                       | ❌        |

---

## Credential Requirements

To use Amazon S3, you need an AWS IAM user or role with permissions to:

- Put objects (`s3:PutObject`)
- Create folders (`s3:PutObject`)
- Optionally assume roles (`sts:AssumeRole`) if `role_arn` is used

Ensure the credentials provided have appropriate access to the target bucket and path.

---

## FAQs

### Can I write to MinIO or other S3-compatible storage?

Yes. Set the `aws_endpoint` field to your custom endpoint URL (e.g., `https://play.min.io`). Ensure your credentials and permissions are configured accordingly.

### How are files named in S3?

Each batch is one file:
`<object_key_path>/<table>/[<date_partition_format>/]<YYYYMMDD-HHMMSS-microseconds>-<8 hex>.<file_type>`,
the time being the batch's, in UTC.

### What happens if I don’t set `date_partition_format`?

Files will be written directly into the specified path without date-based folder partitioning.

### What if both `role_arn` and access keys are set?

The access keys are used and `role_arn` is not. The role is assumed only when no keys are
given, with the credentials of the environment (an instance profile, `AWS_*` variables);
`role_session_name` names the session (`mage-data-integration` by default). The Rust
destination asks for the role's keys again five minutes before they expire, so a long sync
does not fail after the first hour.

---

## Columns

Each batch's columns are its records' fields, in the order they first appear, typed from
the values: a column the schema types as integer, or whose values are all integers, is a
nullable 64-bit integer; numbers are doubles; text is text; objects and arrays are Parquet
structs and lists. A column whose values mix kinds pyarrow cannot store together (text and
numbers, objects and text, booleans and integers, integers past 64 bits) is written as
text: JSON for objects and arrays.

Columns with `format: date-time` are timestamps read as ISO 8601: in UTC when the values
carry an offset, without a time zone when none does. Text that is not ISO 8601 fails the
batch, naming the column. In CSV files, objects and arrays are JSON.

### Exact numbers

Columns with `format: decimal` hold the numbers of a database's decimal and numeric
columns. With a declared scale (`multipleOf`, such as 0.01 for `decimal(12, 2)`), Parquet
files store them as `decimal(38, scale)` and CSV files as their digits; without one, as
text with every digit. Before 0.9.4 they were doubles, which hold about 16 significant
digits: 1234567890123456.78 was written as 1234567890123456.8. A value with more digits
past the scale is rounded half away from zero; one with more than 38 digits fails the
batch, naming the column.

A table whose newest Parquet file has such a column as a double keeps writing it as a
double, so the files of one table keep one type; a decimal or text column keeps its type
the same way. When the newest file cannot be read, the run writes doubles and logs a
warning that says why. `exact_numbers: false` writes doubles for every column.

pandas reads a decimal column as `Decimal` objects, and adding a `Decimal` to a float
raises `TypeError`: use `df[column].astype(float)` where code needs floats.

## The Rust destination

This destination runs on the engine (`mage-service`), which `uv pip install
"mage-ml[integrations]"` installs on Linux x86_64 and aarch64 and macOS on Apple silicon;
elsewhere run MageML in Docker. MageML's Python program was removed once the engine's
matched it: the same columns, types, values and pandas
metadata in Parquet, the same text in CSV. Compared with it on 1M records into MinIO (Apple
silicon):

| | Python program (removed) | Engine |
| --- | --- | --- |
| 1M records, Parquet | 12.1 s, 1.6 GB | 2.6 s, 610 MB |
| 1M records, CSV | 15.6 s, 1.7 GB | 2.4 s, 615 MB |

The [S3 export tutorial](../../guides/s3-rust-destination.md) exports a million-row table to Parquet
and checks the files.

---

## Related Resources

- [Amazon S3 Documentation](https://docs.aws.amazon.com/s3/)
- [IAM Policy Reference](https://docs.aws.amazon.com/IAM/latest/UserGuide/access_policies.html)
- [MinIO Documentation](https://min.io/docs/minio/linux/index.html)
