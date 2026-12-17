---
name: mageml-data-lake
description: Uses files as the storage layer, with partitioned Parquet, Delta and Iceberg tables read by DuckDB or Polars. Use when building a lake or lakehouse, a table needs history or merges, or small files pile up.
---

# Files as the storage layer

Three levels, each adding guarantees:

| Level | What it adds | Write with |
| --- | --- | --- |
| Partitioned Parquet (`day=2026-01-31/`) | Cheap storage, scans that skip folders | Python, R or Rust writers (`mageml-object-storage`) |
| Delta Lake | Atomic commits, merges, time travel, schema checks | `write_deltalake` in batch; the Delta stream sink |
| Apache Iceberg | The same, through a catalog many engines share | The Iceberg stream sink (REST catalog); Spark |

Choose Delta or Iceberg when tables are updated (merges, deletes), read while written, or
need history; plain Parquet when each period is written once.

## Use another skill when

| The task | Skill |
| --- | --- |
| Read and write single files in a bucket | `mageml-object-storage` |
| The Delta and Iceberg stream sinks | `mageml-stream-pipeline`, `mageml-kafka` |
| Tables on a Spark cluster | `mageml-spark` |
| Share a Delta table with outsiders | `mageml-share-data` |
| Query the files with SQL or Polars | `mageml-duckdb`, `mageml-polars` |
| Grain, keys and history of the tables | `mageml-data-modeling` |

## Delta in batch

```python
from deltalake import DeltaTable, write_deltalake

write_deltalake(uri, orders, mode='overwrite', predicate=f"day = '{day}'",
                partition_by=['day'])      # replace the run's day, atomically
DeltaTable(uri).merge(orders, predicate='t.id = s.id', source_alias='s', target_alias='t') \
    .when_matched_update_all().when_not_matched_insert_all().execute()   # upsert
```

Checked behaviors and gotchas (a row outside the predicate fails the write, a new column
needs `schema_mode='merge'`, S3 locking): `mageml-export-data`
(`references/destinations.md`).

## Iceberg

Streams append to Iceberg through a catalog (`catalog: {type: rest, uri, warehouse}`),
create the table from the first messages, partition it (`day(ts)`, `bucket(16, id)`), and
can write each message exactly once from Kafka. Batch writes to Iceberg go through Spark
(`mageml-spark`) or a stream run bounded with `stop_at: end` (`mageml-stream-pipeline`).

## Reading

| Reader | How |
| --- | --- |
| Polars | `pl.scan_parquet('s3://lake/orders/**/*.parquet', hive_partitioning=True)`; `pl.scan_delta(uri)` |
| DuckDB | `read_parquet('s3://lake/orders/*/*.parquet', hive_partitioning = true)`; `delta_scan(uri)` (`mageml-duckdb`) |
| Rust | `Storage::connect()?.scan_parquet(...)` |
| Spark, Trino | Through the table's catalog |

## Keep it healthy

| Problem | Do |
| --- | --- |
| Many small files (streams, frequent runs) | Compact: Delta `DeltaTable(uri).optimize.compact()`; Iceberg through the catalog's or Spark's maintenance |
| Metadata grows with every commit | Delta `vacuum`; Iceberg `expire_snapshots` on the sink, then `remove_orphan_files` |
| Time travel needed back to a day | Keep snapshots that long before expiring them |

## MageML's own outputs in storage

Block outputs can live in object storage too: `remote_variables_dir: s3://bucket/prefix`
(or `gs://`) in the project's `metadata.yaml`, beside `variables_dir`. That stores MageML's
copies; your lake tables are written by exporters.

## Done when

| Claim | Evidence |
| --- | --- |
| The level fits the need | Plain Parquet where each period is written once; Delta or Iceberg where rows are updated or read while written |
| A rerun replaces its period | After running one period twice, a count of that period is unchanged |
| Readers skip partitions | A query filtered on the partition column reads only its folders (`.explain()` in Polars, `EXPLAIN` in DuckDB) |
| Files are a sane size | A listing of one partition shows files of about 100 MB to 1 GB, not thousands of small ones |
| Upkeep is scheduled | Compaction and the removal of old versions run as a pipeline with a trigger |

## Gotchas

- **Compaction and vacuum race with writers**: schedule them when writers pause, or use the
  table format's concurrency guarantees.
- **Partition by what queries filter on**, by day for most event data; partitions of a few
  MB each are too small.
- **Two writers to one Delta table on S3** need a locking provider (`mageml-export-data`).
