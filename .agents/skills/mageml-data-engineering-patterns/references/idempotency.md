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
