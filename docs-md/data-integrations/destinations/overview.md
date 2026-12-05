# Destinations technical documentation

*A destination is a system where you want the data to be exported. A destination can be a 3rd party API, SaaS, database, data warehouse, or a data lake.*

## Singer spec

MageML uses the data engineering community standard for data integrations called the
[Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

In addition,
MageML further standardizes the spec and provides common classes and methods to make implementing them easier and faster.

## Output of Singer taps

From 0.7.0, the destinations on the engine take what standard Singer taps write (singer-io's
tap-postgres, tap-mysql, tap-mongodb and others), not only MageML's own sources. CI replays
their recorded output into the PostgreSQL and MySQL destinations.

| A tap writes | The destination |
| --- | --- |
| A SCHEMA without `replication_method` (MageML's sources always name one) | writes the stream as INCREMENTAL, and upserts on its `key_properties` when it has no `unique_constraints`, so a tap's next run, which reads its bookmark's row again, doubles nothing |
| Bookmarks keyed by `tap_stream_id` that name every stream | saves the STATE once every stream of its batch is written; a batch with a failed stream saves no such state |
| Record fields its SCHEMA does not declare (tap-mongodb declares only the fields it types, and not `_id`) | adds a column for each, typed from its values (string when they disagree) |
| `{}`, or `anyOf` with `{}`, as a field's schema | a JSON column (`JSONB` in PostgreSQL, `JSON` in MySQL); a typed option of the `anyOf` wins |
| `NaN`, versions, ACTIVATE_VERSION, `time_extracted` | writes `NaN` in PostgreSQL and NULL in MySQL, which has no NaN; the rest is read and not stored |

The destination writes one stream per run into the table its config names, as MageML
runs it. Number columns are `DOUBLE PRECISION`, so digits past about 15 are rounded.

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
