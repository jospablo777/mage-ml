---
name: mageml-object-storage
description: Reads and writes files on S3, GCS, Azure Blob, IBM COS, MinIO and R2 from Python, R, Rust and DuckDB. Use when a pipeline loads or lands files in buckets, scans partitioned folders, or picks up new files each run.
---

# Files in object storage

A bucket is not a filesystem: listing costs a request per 1,000 keys, there are no real
folders, and an object is replaced whole. Lay files out so each run reads and writes its
own prefix, and read many files with a scanner that skips what the query doesn't need.

## Use another skill when

| The task | Skill |
| --- | --- |
| The profile, its credentials and TLS | `mageml-connect-data` |
| Tables on files: partitions, Delta, Iceberg | `mageml-data-lake` |
| Write a block's result, safe to rerun | `mageml-export-data` |
| SQL over the files | `mageml-duckdb` |
| IBM Cloud Object Storage specifics | `mageml-ibm-cloud` |
| Copy every new file into a destination | `mageml-data-integration` |
| MageML's own outputs in a bucket | `mageml-run-server` |

## Connect

One `io_config.yaml` profile per store; credentials from secrets (`mageml-connect-data`):

| Store | Profile keys |
| --- | --- |
| Amazon S3 | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` (or an instance role) |
| MinIO, Cloudflare R2, other S3-compatible | The same, plus `AWS_ENDPOINT` (`http://minio:9000`) |
| IBM Cloud Object Storage | `IBM_COS_ENDPOINT` with `IBM_COS_HMAC_ACCESS_KEY_ID` and `IBM_COS_HMAC_SECRET_ACCESS_KEY` (every language), or `IBM_CLOUD_API_KEY` (Python blocks only) (`mageml-ibm-cloud`) |
| Google Cloud Storage | `GOOGLE_SERVICE_ACC_KEY_FILEPATH` or `GOOGLE_SERVICE_ACC_KEY` |
| Azure Blob Storage | `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_TENANT_ID` |

## Lay out files by period

```text
s3://shop-lake/orders/day=2026-01-31/orders.parquet
s3://shop-lake/orders/day=2026-02-01/orders.parquet
```

- One prefix per period (`day=`, `hour=`): a run writes its own, a rerun replaces it, and
  a scan with `day = ...` reads one folder (Hive partitioning).
- Parquet with Zstd for data; CSV only for people and old tools.
- Aim for files of 100 MB to 1 GB; thousands of small files make every scan slow.

## Python

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.s3 import S3
from mage_ai.settings.repo import get_repo_path


@data_exporter
def land_orders(orders, **kwargs):
    """The run's day in its own folder: a rerun replaces it."""
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    S3.with_config(config).export(
        orders, 'shop-lake', f"orders/day={kwargs['day']}/orders.parquet",
    )
```

`S3.with_config(config).load(bucket, key, polars=True)` reads one object back (whole, into
memory). `GoogleCloudStorage`, `AzureBlobStorage` and `IBMCloudObjectStorage` work the same
way.

For many files or files larger than memory, scan them lazily with Polars:

```python
import datetime as dt

import polars as pl

from mage_ai.data_preparation.shared.secrets import get_secret_value


@data_loader
def load_orders(**kwargs):
    """Reads only the run's day folder, only the columns used."""
    orders = pl.scan_parquet(
        's3://shop-lake/orders/**/*.parquet',
        hive_partitioning=True,
        storage_options={
            'aws_access_key_id': get_secret_value('lake_access_key'),
            'aws_secret_access_key': get_secret_value('lake_secret_key'),
            'aws_region': 'us-east-1',
            # For MinIO or another S3-compatible store over plain HTTP:
            # 'aws_endpoint_url': 'http://minio:9000', 'aws_allow_http': 'true',
        },
    )
    day = dt.date.fromisoformat(kwargs['day'])
    return orders.filter(pl.col('day') == day).select('id', 'amount', 'day').collect()
```

Polars types `day=2026-01-31` as a date; the filter skips the other folders.

## R, Rust and DuckDB

| Language | Read | Write |
| --- | --- | --- |
| R | `read_s3("s3://shop-lake/orders/day=2026-01-31/orders.parquet")`; many files: `arrow::open_dataset(s3_filesystem()$path("shop-lake/orders"))` with `dplyr::filter()` | `write_s3(df, "s3://...")` |
| Rust | `Storage::connect()?.scan_parquet("s3://shop-lake/orders/*.parquet")?.filter(...)` (feature `storage`) | `.write_parquet(&frame, "s3://...")?`, `.sink_parquet(lazy, ...)` for larger than memory |
| SQL (DuckDB) | `SELECT ... FROM read_parquet('s3://shop-lake/orders/*/*.parquet', hive_partitioning = true)` | `COPY ... TO 's3://...' (FORMAT parquet)` |

- R's dataset reads `day` as text, where Polars reads a date; cast before comparing.
- Rust's `Storage` takes the same profile keys; S3, `gs://` and `az://` paths, and local
  ones. Its `scan_parquet` pushes filters and column choices into the files.
- DuckDB's S3 secrets and httpfs: `mageml-duckdb`.

## Pick up new files each run

| Files arrive | Do |
| --- | --- |
| In a folder per period you know (`day=`) | Read the run's folder; a backfill reruns old days (`mageml-backfills-and-partitions`) |
| Anywhere, at any time | An integration pipeline's file source with incremental sync by modified time (`mageml-data-integration`) |
| Anywhere, and you need custom parsing | List with a paginator, keep the keys already loaded in the destination, load the rest |

```python
pages = S3.with_config(config).client.get_paginator('list_objects_v2').paginate(
    Bucket='shop-lake', Prefix='inbox/',
)
keys = [item['Key'] for page in pages for item in page.get('Contents', [])]
```

`list_objects_v2` returns 1,000 keys per call; the paginator follows them. Keep the loaded
keys in the destination (a `loaded_files` table written in the same transaction as the
rows), not in a local file: then a restored or rerun destination and its record agree.

## Check it

```bash
mage run <project> <pipeline> --var day=2026-01-31
mage outputs show <project> <pipeline> load_orders
```

## Done when

| Claim | Evidence |
| --- | --- |
| The profile reaches the bucket | A loader that reads one known object passes with `mage run <project> <pipeline> --block-uuid <block>` |
| A run owns its prefix | The run writes under its period (`day=<day>/`), and a rerun leaves the same objects, not more |
| Reads skip what they don't need | The block scans (`scan_parquet`, `read_parquet` with a glob and a filter) and does not load whole objects to filter them |
| No key is in a file | Credentials come from a secret, an environment variable or the machine's role |
| The data is what was written | `mage outputs show <project> <pipeline> <block>` of a block that reads it back has the same rows and types |

## Gotchas

- **`S3.load` reads the whole object into memory** and ignores `limit`; use a scan for
  large files.
- **Object stores replace whole objects**: no appends. Write a new object per run or per
  batch, and compact small files on a schedule.
- **A folder rerun can leave old files**: a run that wrote 3 files yesterday and writes 2
  today leaves the third. Delete the prefix's objects before writing, or write one file
  per run.
- **Region and endpoint**: a wrong `AWS_REGION` answers with a redirect or
  `AuthorizationHeaderMalformed`; MinIO and R2 need `AWS_ENDPOINT`, and plain HTTP needs
  `aws_allow_http` in Polars.
- **Listing is the slow, paid part**: don't list a whole bucket each run; list the run's
  prefix.
