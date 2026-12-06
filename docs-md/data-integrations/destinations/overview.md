# Destinations technical documentation

*A destination is a system where you want the data to be exported. A destination can be a 3rd party API, SaaS, database, data warehouse, or a data lake.*

## Singer spec

MageML uses the data engineering community standard for data integrations called the
[Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

In addition,
MageML further standardizes the spec and provides common classes and methods to make implementing them easier and faster.

## Output of Singer taps

From 0.7.0, the PostgreSQL, MySQL, SQL Server and Trino destinations take what standard
Singer taps write (singer-io's tap-postgres, tap-mysql, tap-mongodb and others), not only
MageML's own sources; the ClickHouse, MongoDB, Elasticsearch and OpenSearch destinations
read taps as singer-sdk targets do, and the file, Kafka, Delta Lake and Amplitude
destinations take a tap's stream as before. CI replays the taps' recorded output into
PostgreSQL and MySQL.

| A tap writes | The destination |
| --- | --- |
| A SCHEMA without `replication_method` (MageML's sources always name one) | writes the stream as INCREMENTAL, and upserts on its `key_properties` when it has no `unique_constraints`, so a tap's next run, which reads its bookmark's row again, doubles nothing |
| Bookmarks keyed by `tap_stream_id` that name every stream | saves the STATE once every stream of its batch is written; a batch with a failed stream saves no such state |
| Record fields its SCHEMA does not declare (tap-mongodb declares only the fields it types, and not `_id`) | adds a column for each, typed from its values (string when they disagree) |
| `{}`, or `anyOf` with `{}`, as a field's schema | a JSON column (`JSONB` in PostgreSQL, `JSON` in MySQL); a typed option of the `anyOf` wins |
| A RECORD's `version` and ACTIVATE_VERSION | keeps each row's version in a `_mage_table_version` column; at an ACTIVATE_VERSION that follows rows of its version, PostgreSQL and MySQL delete the stream's rows of other versions, so a FULL_TABLE sync drops what the source deleted. Rows without a version stay, and an incremental stream keeps one version across runs, so nothing of it goes. The other destinations keep every row |
| A message of a type it does not know | logs and skips it, as singer-python reads it |
| BATCH messages (singer-sdk's batch mode: the records in files the message names) | writes the records of each file in the message's place, a line at a time. Files on this machine (`file://`), JSON lines, gzip or not. Parquet files and object storage (`s3://`, ...) stop the run with what to set in the tap's `batch_config` |
| `NaN`, `time_extracted` | writes `NaN` in PostgreSQL and NULL in MySQL, which has no NaN; `time_extracted` is read and not stored |

The destination writes one stream per run into the table its config names, as MageML
runs it. Number columns are `DOUBLE PRECISION`, so digits past about 15 are rounded; a
string with `"format": "singer.decimal"` (singer-python's and singer-sdk's exact numbers,
also MageML's Google Ads and Google Sheets sources) keeps every digit in a `NUMERIC` column
in PostgreSQL and `DECIMAL(65,30)` in MySQL. SQL Server and Trino keep such values as text.

## Folder structure

Destinations are defined in the `mage_integrations/destinations/` directory.

All destinations should be a subclass of the `Destination` class defined in
`mage_integrations/destinations/base.py`.

## Configs

* `maximum_batch_size_mb`: the size of a batch, in megabytes of record lines (100 by
  default). A batch is written at once, so it sets the destination's memory, whatever the
  stream's size: on the engine, about 4 times the batch. The S3 Parquet destination peaks at
  124 MB with 10, 273 MB with 50, 455 MB with 100, in about the same time. Lower it where
  memory is tight.

## Contribute

To contribute a destination, see [Add a new destination](../../contributing/data-integrations/add-new-destination.md).
