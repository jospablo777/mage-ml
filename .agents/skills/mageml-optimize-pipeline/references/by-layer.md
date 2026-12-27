# Faster by layer

Where a block's own time goes, and what to change, per language and database. Each number
is MageML's measurement on a laptop unless it says otherwise.

## Where a run's time goes

| Part | Cost |
| --- | --- |
| A job process (block by block only) | About 1 s to start a block, plus 0.5 to 0.7 s of first use; fusion pays it once per stage |
| Storing a block's output | About 80 ms per million rows as Parquet, plus 0.1 to 0.2 s of run records |
| A cached Rust block | About 10 ms to start; inside a fused stage, 10 ms in, 30 to 50 ms running, 10 ms out on a million rows |
| A run's fixed cost | About 1.7 s (scheduler, process, outputs); the engine's warm workers cut scheduled runs to about a third |

## pandas

- Vectorize: column expressions, `merge`, `groupby().agg()`; never `iterrows` or `apply`
  over rows on large frames.
- Keep text as `str` (pandas 3's default); `object` columns make a fused stage store and
  reload the frame.
- Read databases with the Arrow paths: `load(..., exact_types=True)` or `polars=True`
  (DuckDB: 0.04 s against 4.3 s for a million rows through `read_sql`).
- Large or growing tables: Polars instead.

## Polars

- Build lazily (`pl.scan_parquet`, `.lazy()`), filter and select early, `collect()` once:
  the query optimizer pushes filters and column choices into the scan.
- A `pl.DataFrame` stream transformer takes each batch as one table, no Python object per
  message (694,000 messages a second against 487,000 for dicts).
- Large tables: return a `LazyFrame`. It goes to storage in batches and the next block scans
  the file; a block that returns its input unchanged writes nothing.
- Polars and pandas share a process: switching between them costs nothing in a fused stage.

## Rust

- Give Rust whole chains of heavy steps: consecutive Rust blocks compile into one program
  with one Polars plan; only the last block's output is computed.
- Moving Polars steps from Python to Rust doesn't make them faster: same engine, and the
  Python package is newer and has SIMD. The gain is in chains (one plan, nothing stored in
  between) and in code that isn't Polars. Measure one block before moving a pipeline.
- A `select` that mixes `is_in(list)` with aggregations can hold whole columns in memory in
  the streaming engine; a chain of `eq` or `neq` runs in batches.
- Read databases with the `mage` crate's clients (PostgreSQL binary COPY) and files with lazy
  scans; write with the clients' bulk paths (`mageml-rust-blocks`).
- Build once for every block: `MAGE_RUST_FEATURES` or the workspace's features
  (`mageml-rust-environment`), and `mage rust build` before runs so the first run doesn't
  compile.

## R

- A run of R blocks shares one session: make R steps a run, not scattered single blocks.
- Pin packages in `rv.lock`; an environment check runs again only when its files change.
- Hand R small, prepared tables (aggregates) rather than raw millions of rows.

## SQL and databases

- Push filters, joins and aggregations into the query; load only the columns used.
- Consecutive PostgreSQL, DuckDB or ClickHouse SQL blocks with write policy `replace` chain
  as views and run as one query (`mageml-sql-blocks`).
- PostgreSQL: indexes on join and filter keys, `EXPLAIN ANALYZE` the slow query, COPY for
  bulk writes (`mageml-postgres`).
- DuckDB: one writer per file, `SET memory_limit` and `threads` in a raw block for
  containers, Parquet over CSV (`mageml-duckdb`).
- Warehouses that bill by bytes scanned: partition pruning and column selection cut cost as
  well as time.

## Services and streams

- An exported service runs a pipeline without the scheduler, database and editor: 0.24 s
  for 3 million rows in Rust or Polars (`mageml-export-service`).
- Streams: `batch_size`, partitions and instances, and a Rust or `pl.DataFrame` transformer
  (`mageml-kafka`).
