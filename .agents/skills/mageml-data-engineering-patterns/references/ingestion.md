# Ingestion patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 2. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Full Loader | Copy a whole dataset each time; small or without a change marker | A data integration stream with `FULL_TABLE` replication, or a loader block plus an exporter with `if_exists='replace'` | Volume grows; readers must not see a half-written table (write to a new table, then swap, or let the destination's transaction cover it) |
| Incremental Loader | Copy only rows added or changed since the last run | Data integration `INCREMENTAL` replication with a bookmark column; or a loader filtered by the run's partition (`partitions:` with `key: day`) or by `{{ execution_date }}`; the "Incremental load" SQL template | Physically deleted rows are never seen; a backfill of a long range moves a lot at once, so backfill in chunks |
| Change Data Capture | Get every insert, update and delete as it happens | `LOG_BASED` replication of the PostgreSQL, MySQL, SQL Server, MongoDB and DynamoDB sources; stream sources reading a PostgreSQL slot or MySQL binlog (`mageml-stream-pipeline`) | Setup on the database (logical replication, binlog); only changes after setup are captured, so copy the table first (`snapshot`); slots keep logs until read |
| Passthrough Replicator | Copy a dataset between environments as it is | A data integration pipeline from source to destination with no transformer | Types can shift across systems (dates, decimals); keep production isolated; personal data must not leave where it may not go |
| Transformation Replicator | Copy a dataset while changing it (dropping or masking columns) | A data integration pipeline with a transformer block between source and destination | Keep the list of sensitive columns current; check types after the change |
| Compactor | Many small files make reads slow and storage costly | A scheduled maintenance pipeline that runs the table format's compaction (`OPTIMIZE`, rewrite data files) and vacuums old files for Delta and Iceberg tables streams write | Compaction costs compute; schedule it, and vacuum what it replaced |
| Readiness Marker | Start only when the upstream data is complete | A sensor block (`check_status` on the upstream pipeline, a file or flag in storage, a query); partitions with `upstream:` and `schedule: on_upstream` | A convention nobody enforces fails silently; define "complete" with the producer, including late data |
| External Trigger | Run when data arrives at irregular times, not on a clock | An API trigger the producer calls (`mageml-triggers`); a stream source for continuous arrival; an after-run trigger when the producer is another MageML pipeline | Polling wastes resources; an API call carries little context, so pass it as typed variables; plan how to replay a missed call |

## Decisions and traps

What the chapter adds beyond the table, as rules to apply when building the load.

- **Bookmark on when a row was written, not when its event happened.** An incremental load
  that filters on event time skips rows that arrive late for a period it already read. Use
  the source's `updated_at` or ingestion time as the bookmark column; keep event time for
  partitioning the result.
- **Bound every incremental run to its own window** (`updated_at >= start AND updated_at <
  end` of the run's partition), not "everything since the bookmark". A backfill is then
  many small runs that can go in parallel, instead of one full load with no memory limit.
- **Deletes are invisible to a bookmark.** A row removed at the source stays in the copy
  forever. Ask the source for soft deletes (a `deleted_at` column), or use log-based
  replication, which sees deletes (`mageml-cdc`).
- **A full replace needs a reader's view of it.** While the table is rebuilt, readers see
  none or half of it. Replace inside the destination's transaction, or write the new
  version beside the old and switch (the Proxy pattern, `idempotency.md`). Keeping the old
  version is also the rollback.
- **Change capture turns a table into a stream.** A join that finds no match may only be
  early: the other side hasn't arrived. Changes carry an operation and a commit time;
  decide what the consumer does with each. Capture starts at setup: take a snapshot first.
- **Replicate bytes, not meanings.** A copy between environments that parses and rewrites
  values changes them (dates, decimals, float rounding). Copy with the store's own copy
  command or as raw text, and copy what gives the data its sense: a Delta table's log, a
  topic's headers and order. Let the owner of the data push it; a pull from production is a
  load production didn't plan for.
- **"Ready" must be a signal, and closed must stay closed.** A consumer that starts on a
  schedule reads half a partition some day. Give it a signal (a sensor on the upstream
  run, a partition with `upstream:`); and agree that a published partition changes only
  through a declared rerun, which marks what depends on it as stale.
- **An event that starts a run must say why.** Pass the event's identity, time and source as
  typed variables of the trigger, so a failed run can be understood and replayed; and keep
  the event when the trigger fails (a queue with a dead-letter, not a lost HTTP call).
- **Compaction is a pipeline of its own**: schedule it outside the load, on a table format
  with transactions, and vacuum after it, knowing vacuum ends time travel to older versions.
