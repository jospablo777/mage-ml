# Destinations technical documentation

*A destination is a system where you want the data to be exported. A destination can be a 3rd party API, SaaS, database, data warehouse, or a data lake.*

## Singer spec

MageML uses the data engineering community standard for data integrations called the
[Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

In addition,
MageML further standardizes the spec and provides common classes and methods to make implementing them easier and faster.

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
