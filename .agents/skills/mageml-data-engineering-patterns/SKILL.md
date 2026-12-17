---
name: mageml-data-engineering-patterns
description: Picks and implements data engineering design patterns in MageML. Use when designing or reviewing ingestion, incremental loads, error handling, idempotency, fan-out and fan-in, storage layout or observability.
---

# Data engineering patterns in MageML

Most data engineering problems have a known shape and a known answer. This skill names the
problem, picks the pattern, and shows the MageML feature that implements it, so the answer
is built from MageML's own pieces instead of custom code.

The pattern names and catalog follow *Data Engineering Design Patterns* by Bartosz Konieczny
(O'Reilly). Copyright 2025 Bartosz Konieczny, 978-1-098-16581-9. The descriptions here, and the
"Decisions and traps" of each reference, summarize in our words what the book discusses per
pattern; the MageML mappings are MageML's. Read the book for each pattern's full discussion
and examples.

## Use another skill when

| The task | Skill |
| --- | --- |
| Design the whole pipeline | `mageml-design-pipeline` |
| Write the exporter the pattern calls for | `mageml-export-data` |
| Periods, backfills and late data in MageML | `mageml-backfills-and-partitions` |
| Guards against failures | `mageml-robustness` |
| Rules on rows, quarantine | `mageml-data-quality` |
| Grain, keys and history of tables | `mageml-data-modeling` |
| Streams: windows, state, dead letters | `mageml-stream-pipeline` |

## From what you hear to the pattern

| What the person says | Pattern | Reference |
| --- | --- | --- |
| "The rerun doubled the rows" | Data Overwrite, Merger | [idempotency](references/idempotency.md) |
| "The retry wrote half, then all of it again" | Transactional Writer with an overwrite or a key | [idempotency](references/idempotency.md) |
| "After the backfill the table looked wrong for hours" | Stateful Merger; backfill in order | [idempotency](references/idempotency.md) |
| "Readers saw an empty table during the load" | Proxy, Transactional Writer | [idempotency](references/idempotency.md) |
| "The load takes longer every day" | Incremental Loader, Horizontal Partitioner | [ingestion](references/ingestion.md), [storage](references/storage.md) |
| "Rows deleted at the source are still here" | Change Data Capture, or soft deletes | [ingestion](references/ingestion.md) |
| "The job started before the data was complete" | Readiness Marker | [ingestion](references/ingestion.md) |
| "The file arrives at any time of day" | External Trigger | [ingestion](references/ingestion.md) |
| "One bad record stops everything" | Dead-Letter | [errors](references/errors.md) |
| "The same event arrives twice" | Windowed Deduplicator, Keyed Idempotency | [errors](references/errors.md), [idempotency](references/idempotency.md) |
| "Yesterday's numbers changed", "events arrive days late" | Late Data Detector, then an Integrator | [errors](references/errors.md) |
| "Where did 30% of the rows go?" | Filter Interceptor | [errors](references/errors.md) |
| "It failed at hour three and started over" | Checkpointer | [errors](references/errors.md) |
| "Add the customer's region to each order" | Static Joiner (versions if reruns must match) | [data-value](references/data-value.md) |
| "Group clicks into visits" | Incremental or Stateful Sessionizer | [data-value](references/data-value.md) |
| "This runs only on month end", "run B after A" | Exclusive Choice, Isolated Sequencer | [data-flow](references/data-flow.md) |
| "Two runs at once corrupt it" | Single Runner | [data-flow](references/data-flow.md) |
| "Delete this person's data", "analysts must not see emails" | Vertical Partitioner, Fine-Grained Accessor, Pseudo-Anonymizer | [security](references/security.md) |
| "Queries scan everything" | Horizontal Partitioner, Sorter, Bucket, Metadata Enhancer | [storage](references/storage.md) |
| "The dashboard query takes minutes" | Dataset Materializer, Denormalizer | [storage](references/storage.md) |
| "Bad data reached the dashboard" | Audit-Write-Audit-Publish, Constraints Enforcer | [quality](references/quality.md) |
| "A renamed column broke three teams" | Schema Compatibility Enforcer, Schema Migrator | [quality](references/quality.md) |
| "Nobody noticed the feed stopped", "today has half the rows" | Flow Interruption Detector, Skew Detector | [observability](references/observability.md) |
| "Which reports use this table?" | Dataset Tracker, Fine-Grained Tracker | [observability](references/observability.md) |

## Steps

1. **Name the problem** in one sentence: "a daily load must not duplicate rows when rerun",
   "late events must land in the right day", "a bad record must not stop the stream".
2. **Open the reference for its area** and pick the pattern whose problem matches. Each
   reference has a table (pattern, problem, the MageML feature, what to watch for) and a
   "Decisions and traps" section: the choices the patterns force and what goes wrong on a
   rerun or a backfill.

   | The problem is about | Reference |
   | --- | --- |
   | Getting data in: full, incremental, CDC, replication, readiness, events | [references/ingestion.md](references/ingestion.md) |
   | Bad, duplicated or late records; resuming after failure | [references/errors.md](references/errors.md) |
   | Reruns, retries and backfills that must not duplicate or lose data | [references/idempotency.md](references/idempotency.md) |
   | Enriching, decorating, aggregating, sessions, ordering | [references/data-value.md](references/data-value.md) |
   | Ordering steps and pipelines, fan-in, fan-out, branches, concurrency | [references/data-flow.md](references/data-flow.md) |
   | Deleting personal data, access, encryption, anonymizing, credentials | [references/security.md](references/security.md) |
   | Partitioning, layout, read speed, normalizing | [references/storage.md](references/storage.md) |
   | Enforcing quality, schemas, observing quality | [references/quality.md](references/quality.md) |
   | Detecting stopped flows, skew, lag, missed SLAs, lineage | [references/observability.md](references/observability.md) |

3. **Implement it with the MageML feature the reference names**, following that feature's
   skill. Prefer the built-in feature (an upsert, a partition, a data contract, a dead-letter
   sink) over code that redoes it in a block.
4. **Prove it by forcing the case**: the pattern's promise is checked by making the thing it
   guards against happen.

   | The promise | Force it | It holds when |
   | --- | --- | --- |
   | Reruns don't duplicate | `mage run` the same period twice | The destination's row count and distinct keys are the same after both |
   | Late rows land in their period | Add a row dated in a closed period, run again | It is in that period's output; periods that depend on it are marked stale |
   | A bad record doesn't stop the run | Put one broken record in the input | The run completes, the record is in the quarantine or dead letters with its reason, counts add up |
   | Readers never see a half load | Kill the run mid-write | The table readers use still holds the previous version |
   | The feed stopping is noticed | Run with an empty input | The monitor or freshness check fires |

## Principles that apply to every pipeline

- **Every write is safe to repeat.** Runs are retried and backfilled; a write either
  replaces what it owns (a partition, a table) or upserts by key.
- **Load what changed, not everything**, once data is large: an incremental bookmark, CDC, or
  a partition per period.
- **Separate raw from curated.** Land source data as it came, then transform into what
  consumers read, so a bug downstream is fixed by rerunning, not by loading again.
- **A bad record is data, not a crash.** Route it aside (quarantine, dead letter) with its
  reason, and keep the good ones flowing, unless the bad ones make the result wrong.
- **Observe the data, not only the runs.** A completed run can publish stale, empty or
  drifted data; monitors and dataset freshness catch it.
- **Each block shows its step** in its own code, so a reader can follow the pipeline.

Designing a whole pipeline from requirements: `mageml-design-pipeline`.

## Done when

| Claim | Evidence |
| --- | --- |
| The problem is named | One sentence says what must not happen ("a rerun must not duplicate rows") |
| The pattern fits it | The reference's problem statement matches yours, and its consequences are accepted |
| It is built with MageML's feature | The implementation uses the feature the reference names, not a hand-made version |
| It was forced | The case the pattern guards against was made to happen (the table "Prove it by forcing the case"), and the result was the promised one |
| The forced case stays | It is kept as a `@test` or a pytest test |

## Gotchas

- **A pattern solves one problem and creates the next.** Setting bad records aside makes
  results partial; merging makes backfills order-dependent; precomputing makes staleness.
  Read the pattern's traps before choosing it, and tell consumers what changes for them.
- **Patterns combine.** A rerun-safe incremental load is three: a bounded window
  (Incremental Loader), a partition replaced whole (Data Overwrite), one transaction
  (Transactional Writer). Name each when you explain the design.
- **Don't build what MageML has.** A hand-written state table for late partitions, a retry
  loop, a dedup of your own: check the reference's "In MageML" column first.
