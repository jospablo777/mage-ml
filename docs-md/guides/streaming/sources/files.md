# Files (S3, GCS, Azure, folder)

The file source reads the files that land in a bucket or a folder, each file once, and
gives each row to the stream as a message. It reads CSV, JSON lines and Parquet.

## Basic Config

```yaml
connector_type: object_storage
url: s3://landing/orders   # gs://bucket/prefix, az://container/prefix, file:///data/landing
pattern: "*.csv"           # which files under url; * stops at /, ** does not
format: auto               # csv, jsonl, parquet, or auto by each file's extension
```

The transformer gets a list of rows, one JSON object per CSV row, JSON line or Parquet
row. CSV column types are inferred from the whole file, so numbers stay numbers.

## Each file once

The stream keeps the files it found, in order, and the row it read up to. A restart reads
on from that row, in the middle of a file if it stopped there, and finds only new files.
With `delivery: exactly_once`, rows written into PostgreSQL, Iceberg or Delta commit
together with the position, so a crash writes no row twice.

A file is read once it has not changed for `settle_seconds` (5 by default), so a file
being copied is not read half written. `start: latest` leaves the files already there.

## Where it runs

The file source runs on the stream engine: start the stream from the **Run** tab, or run
it as a [service](../../../production/stream-services.md#files). Every setting is listed there.

The [Files to PostgreSQL tutorial](../tutorials/files-to-postgres.md) builds a
stream with it.
