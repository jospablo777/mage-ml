---
name: mageml-data-engineering-patterns
description: Chooses the data engineering design pattern for a problem (ingestion, errors, idempotency, enrichment and aggregation, data flow, security, storage, quality, observability) and implements it with MageML's features. Use when designing or reviewing how a pipeline loads incrementally, handles bad or late records, stays safe to rerun, branches or fans in, protects data, lays out storage, enforces quality or detects problems.
---

# Data engineering patterns in MageML

Most data engineering problems have a known shape and a known answer. This skill names the
problem, picks the pattern, and shows the MageML feature that implements it, so the answer
is built from MageML's own pieces instead of custom code.

The pattern names and catalog follow *Data Engineering Design Patterns* by Bartosz Konieczny
(O'Reilly). Copyright 2025 Bartosz Konieczny, 978-1-098-16581-9. The descriptions here are a
short summary in our words and the MageML mappings are MageML's; read the book for each
pattern's full discussion, examples and trade-offs.

## Steps

1. **Name the problem** in one sentence: "a daily load must not duplicate rows when rerun",
   "late events must land in the right day", "a bad record must not stop the stream".
2. **Open the reference for its area** and pick the pattern whose problem matches:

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
4. **Prove it**: rerun the pipeline and check the pattern's promise holds (no duplicates after
   a rerun, the late record in the right partition, the bad record in quarantine).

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
