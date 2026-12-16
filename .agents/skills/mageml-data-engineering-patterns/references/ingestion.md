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
