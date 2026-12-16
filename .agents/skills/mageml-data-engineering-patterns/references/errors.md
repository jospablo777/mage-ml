# Error management patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 3. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Dead-Letter | A record the code can't process must not stop the rest | Streams: a dead-letter sink (`dead_letter: true` on an exporter), read and replayed from the pipeline's Dead letters tab; batch: a data contract that drops bad rows to a quarantine file (`on_violation: drop`); sinks' `rescued_data_column` | Dead letters pile up unseen: alert on their count; replaying them later can arrive out of order |
| Windowed Deduplicator | The same record arrives more than once | Batch: dedup in the transformer (the "Deduplicate" SQL, R and Rust templates keep the latest row per key) or upsert by key; streams: exactly-once delivery (`delivery: exactly_once`) where the source and sinks support it, or keyed state remembering seen ids | A dedup window bounds memory but misses duplicates outside it; dedup alone doesn't give exactly-once writes |
| Late Data Detector | Know which records arrived after their period was processed | Streams: `event_time` with `lateness_seconds` and `on_late: dead_letter` or `pass`, a watermark per partition, late counts in `/metrics`; batch partitions: `close_after` waits for late data before a period runs | Decide what "late" means with the consumers; the detector only finds them |
| Static Late Data Integrator | Fold late records into periods already produced | Rerun a fixed window of past partitions each run (`mage partitions <project> <pipeline> --run <list>`), or a trigger whose loader always rereads the last N days | Every run redoes the window: cost grows with it; too short a window still misses data |
| Dynamic Late Data Integrator | Rerun only the periods that received late data | Partitions: an upstream partition that completed again marks the downstream one `stale`; run them with `--run stale` | Needs to know which periods changed; reruns of chained pipelines cascade |
| Filter Interceptor | Know why records were filtered out | Count rows removed by each condition in the block and print or test them; data contract warnings count each rule's violations | Counting costs time on large data; SQL filters hide which condition removed a row |
| Checkpointer | Resume long work after a failure instead of starting over | `kwargs['checkpoint']` in Python (`checkpoint.load`, `checkpoint.save`) and `checkpoint_save`/`checkpoint_load` in R for a long block; streams save source positions after each batch commits | Saved progress and written data must agree; at-least-once by default, so writes must be idempotent |
