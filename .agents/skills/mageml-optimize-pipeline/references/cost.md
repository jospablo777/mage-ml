# Warehouse and cloud cost

Time and money follow different rules. A warehouse bills what a query scans or how long a
warehouse runs; object storage bills requests and egress; compute bills hours. Find which
one a pipeline pays before changing it.

## Measure where the money goes

| Platform | Look at |
| --- | --- |
| BigQuery | `region-<r>.INFORMATION_SCHEMA.JOBS`: `total_bytes_billed` per query, by user and day |
| Snowflake | `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY` and `WAREHOUSE_METERING_HISTORY`: credits per warehouse |
| Redshift, ClickHouse, PostgreSQL | Query logs and run time; cost is the cluster's size and hours |
| Object storage | The bill's request counts (LIST, GET) and egress by region |
| MageML's side | `mage run-timeline <project> <run_id>`: how long each block waited and ran |

Multiply by how often it runs: a 2 GB query every 10 minutes is 288 GB a day.

## Read less

- **Filter on the partition column** (BigQuery partitioned tables, Hive folders, Iceberg
  and Delta partitions): only those partitions are read. A filter on an expression of the
  column (`DATE(ts) = ...` on a `ts`-partitioned table may work; `CAST(ts AS STRING)` won't)
  can read everything.
- **Name the columns**: columnar warehouses and Parquet bill and read per column; `SELECT *`
  reads all of them. `LIMIT` doesn't lower BigQuery's bytes billed.
- **Incremental, not full**: process the run's period with partitions
  (`mageml-backfills-and-partitions`) or a bookmark (`mageml-data-integration`), and
  replace that period, instead of rebuilding history every run.
- **Push filters to the source**: in Polars and DuckDB, filter right after the scan so it
  reaches the files (`.explain()` shows it); in a SQL block, filter in the query, not in a
  Python block after loading the table.
- **Aggregate where the data is**: return results, not raw rows, from a warehouse to a
  Python block.

## Run less

- **Editor runs cost money too**: each run of a warehouse SQL block in the editor runs the
  query. Point the dev profile at a sample dataset or a small warehouse
  (`mageml-connect-data`, `mageml-sanitize-data`).
- **Schedule to the data's arrival**, not more often: a pipeline every 5 minutes over data
  loaded hourly pays 11 empty runs. Use sensors or after-run triggers (`mageml-control-flow`,
  `mageml-triggers`).
- **Skip when nothing changed**: a conditional block that checks the source's latest
  timestamp before the expensive block.

## Size the compute

- **Snowflake**: a small warehouse with a short auto-suspend for scheduled work; a larger
  one only for the heavy block, through its own profile (`SNOWFLAKE_DEFAULT_WH`).
- **Executors** start a pod or task per block run: many small blocks pay start-up each
  time (`mageml-heavy-compute`).
- **Object storage**: keep MageML, the bucket and the warehouse in one region (egress);
  write fewer, larger files (listing and GET requests).

## Gotchas

- **Faster can cost more**: parallel blocks on a per-second warehouse finish sooner but
  may run a larger warehouse longer in total.
- **Caches hide cost while testing**: BigQuery and Snowflake return cached results for a
  repeated query for free; measure with the cache off or new parameters.
- **Failed runs are billed too**: a block that fails after its query, then retries, pays
  the query again. Check retries on expensive blocks (`mageml-configure-pipeline`).
