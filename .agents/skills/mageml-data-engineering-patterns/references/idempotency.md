# Idempotency patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 4. Summaries in our words; MageML mappings are MageML's.

A pipeline is idempotent when running it again for the same input leaves the destination as
one run would. Retries, backfills and reruns after a fix all depend on it.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Fast Metadata Cleaner | Remove a dataset or partition cheaply before rewriting it | Raw SQL or an exporter that drops or truncates the run's partition or table (`DROP TABLE`, `TRUNCATE`, `ALTER TABLE ... DROP PARTITION`), then writes; partitioned outputs replace `partitions/<partition>` on rerun | Granularity: you can only clean what is a separate table or partition; databases limit partitions |
| Data Overwrite | Replace exactly the data this run produces | `if_exists='replace'` for tables rebuilt whole; `export_write_policy: replace` for SQL blocks; for one period of a bigger table, delete that period then insert, in one transaction | Rewriting whole files or tables costs I/O; old versions take space until vacuumed |
| Merger | Insert new rows and update existing ones by key | Upserts: `unique_conflict_method='UPDATE'` with `unique_constraints` (PostgreSQL, MySQL, SQL Server, Snowflake, BigQuery, DuckDB, MongoDB); data integration destinations with unique keys; stream sinks' upserts | Needs a real unique key; deletes need their own handling (CDC delete flags); a backfill must merge in order |
| Stateful Merger | Merge a stream of changes into a table, keeping its history right | Stream sinks' `mirror` (the table as the source has it) and `history` (each version kept) modes fed by CDC | Out-of-order changes; history grows without bound unless trimmed |
| Keyed Idempotency | Write each record once, whatever the retries | Deterministic keys (from the record's own fields, not a random id or the load time) plus an upsert or a unique constraint | Keys must not depend on when or how often a record is processed |
| Transactional Writer | Make a write all or nothing | Engine destinations commit each batch in one transaction; the Rust PostgreSQL client writes in one transaction; `delivery: exactly_once` commits sink writes with source offsets | A transaction covers one system; a retry outside it can still duplicate |
| Proxy | Expose a dataset readers can't break and that switches versions atomically | Publish through a view or a registered dataset (`datasets.yaml`) that points at the current table; write the next version beside it, then repoint | It's a convention: protect the underlying tables from direct writes |

In MageML, check idempotency by running a pipeline twice for the same partition or variables
and comparing the destination: row counts and keys must be the same.

## Decisions and traps

- **The unit you replace is the unit you can rerun.** A run that replaces a weekly table
  can't fix one day without redoing the week; a per-customer fix is impossible when the unit
  is a day. Choose the partition (`partitions:` with `key: day`, `hour`, or a value) as the
  smallest thing you will ever need to rerun, and keep within the database's limit on
  partitions and tables.
- **Replace a partition, not the table.** Replacing everything is right for small tables and
  gets slower every day on large ones. Old versions take space until vacuumed.
- **A merge needs a key that never changes.** Without one, a rerun inserts a second copy
  instead of updating. Build the key from the record's own immutable fields.
- **Backfilling a merged table shows the future to the past.** An upserted table holds the
  latest state. Rerunning last Tuesday's run starts from today's table: rows that later
  runs wrote are already there, so until the backfill catches up consumers see a mix no
  normal run ever produced. Two ways out: restore the table to its version from before the
  rerun (table formats with time travel: record each run's version), or keep the raw
  changes with the run they came from, delete from the rerun's time on, and rebuild the
  table by keeping the latest row per key. Either way, backfill in order, oldest first.
- **A transaction makes a write whole, not single.** All-or-nothing protects readers from
  half a write; a retry after the commit, or a backfill, runs the same write again. Pair
  it: delete the run's period and insert it in one transaction, or upsert by key.
- **A key decides "same record"; the store decides what happens next.** A key-value store
  overwrites, a relational table needs an upsert, a log keeps both until compaction: readers
  of a topic see duplicates with the same key for a while and must take the latest.
- **Keys must not depend on the run.** A session id from the wall clock, a random id, or the
  first row a restarted job happens to see gives a new key on every retry.
- **Publish through a name that can be switched.** Write each version to its own table,
  point a view or the registered dataset at it, and take write rights off published
  versions. Readers never see a half-written table, and the last version is the rollback.

Prove idempotency instead of arguing it: run twice for the same period and compare.

```sql
SELECT day, count(*) AS n, count(DISTINCT order_id) AS keys
FROM analytics.orders_daily WHERE day = DATE '2026-01-31' GROUP BY day;
-- the same n and keys after the first run and after the second
```
