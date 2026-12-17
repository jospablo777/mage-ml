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

## Decisions and traps

- **Skipping a bad record is a decision about every consumer.** A run that fails stops
  everyone downstream, which is simple and safe. A run that sets records aside gives
  consumers partial data they may not know is partial. Choose per pipeline: fail when a
  missing record makes the result wrong (money, counts that are compared), set aside when
  the rest is still true.
- **Replaying dead letters is a backfill for everyone downstream.** Replayed records land in
  periods consumers already processed, and their consumers after them. Before replaying,
  decide who reruns; mark replayed rows (a column or metadata saying they were replayed and
  when) so a consumer can tell them from on-time rows. Replayed records arrive out of order.
- **Deduplicating is not writing once.** Dedup inside a run removes repeats in what was
  read; a retry of the run writes its output again. Exactly-once results need an
  idempotent write as well (`idempotency.md`). In a stream, the dedup window is memory:
  duplicates farther apart than the window pass.
- **Two clocks.** Event time is when it happened, processing time is when the pipeline saw
  it. Only event time can be late. Partitioning by processing time has no late data and
  moves the problem to every consumer that needs event time: decide once, at ingestion.
- **A fixed lookback overlaps itself.** If each run redoes the last N periods, backfilling
  three consecutive runs redoes the same periods three times: rerun only the latest. The
  lookback is part of the pipeline, not a second pipeline, or the two collide.
- **Rerun only what changed, once.** Tracking which periods received late rows (their last
  change against their last processing) avoids redoing clean periods; with concurrent runs,
  a period being rerun must be marked, or two runs pick it up. MageML's partitions keep
  that state: an upstream partition that completes again marks the downstream one `stale`.
- **Count what each filter removes.** A join or `WHERE` that silently drops 30% of the rows
  is found weeks later. Count per condition in the block and assert a bound in a `@test`;
  one combined filter can't say which rule removed a row.
- **Saving progress after the write repeats work; before it, loses work.** Checkpoint after
  writing and a crash between the two writes again (at least once); checkpoint before and
  the crash skips (at most once). After, plus an idempotent write, is the safe pair.
  Frequent checkpoints cost time; rare ones cost rework after a failure.
