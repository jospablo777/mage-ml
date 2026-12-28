# mageml (development version)

* `stop_retrying()` fails a block without another attempt, for an error that a
  retry cannot fix.

* `s3_filesystem()`, `read_s3()` and `write_s3()` read an IBM Cloud Object
  Storage profile's `IBM_COS_ENDPOINT` and HMAC keys, so the profile Python
  blocks use for COS works in R blocks. A COS profile with only an IAM API key
  fails with a message naming the HMAC keys.

* `db_connect("duckdb")`, `read_sql()` and `write_table()` on DuckDB wait for
  another process to close the database file, up to `MAGE_DUCKDB_LOCK_TIMEOUT`
  seconds (300), as Python and Rust blocks do, instead of failing at once.

* `checkpoint_load()` and `checkpoint_save()` keep a long block's progress
  across the attempts of its block run, in the files Python and Rust blocks
  use, so a retried attempt resumes where the last one saved.

# mageml 0.1.0

* First release, with MageML 0.1.0. Runs R data loaders, transformers, data
  exporters, custom blocks and conditionals (`#* @condition`, `condition()`),
  exchanges data frames with Python and Rust blocks through Arrow IPC, and
  connects to the databases of a project's `io_config.yaml` and to S3.
* `serve_stream()` runs a streaming pipeline's R transformers in one R session
  that stays up for the stream: each batch of messages arrives as a tibble,
  one row per JSON message, with integers past 2^53 kept as integer64.
