---
name: mageml-backfills-and-partitions
description: Reruns MageML pipelines over history with backfills (a run per date in a range) and keeps periods complete with partitions (a run and output per day, hour or value, with late-data waits, stale detection and catch-up). Use when loading past data, rerunning a range after a fix, making a pipeline process one period per run, handling late data, or finding which periods are missing, failed or stale.
---

# Backfills and partitions

Two ways to run a pipeline for many periods. Prefer **partitions** for pipelines whose work
is naturally one period at a time: MageML then knows each period's state. Use a **backfill**
for a one-off range on a pipeline without partitions.

## Partitions

Declare them in the pipeline's `metadata.yaml`:

```yaml
partitions:
  key: day                  # the variable each partition's run gets: kwargs['day']
  daily:                    # or hourly, weekly, monthly; or values: [eu, us]
    start: 2026-01-01
    timezone: America/New_York
    close_after: 2h         # a day exists 2 hours after it ends: time for late data
  upstream: [orders_raw]    # pipelines with the same partitions this one reads
  schedule: on_close        # run each partition when it closes (or on_upstream)
  catch_up: 30              # at most 30 closed, never-run partitions queued at once
```

- Each partition's run gets the key as a variable and `execution_date` at the partition's
  start; its outputs go to `partitions/<partition>`, so a rerun replaces them.
- Write blocks to process exactly `kwargs['day']`, and exporters to replace or upsert that
  day's rows (`mageml-data-engineering-patterns`, idempotency).
- **States**: `missing`, `queued`, `running`, `failed`, `done`, and `stale` (its code changed,
  or an upstream partition ran again after it). Nothing reruns by itself.

```bash
mage partitions <project> <pipeline>                     # every partition and its state
mage partitions <project> <pipeline> --state stale       # which are stale, and why
mage partitions <project> <pipeline> --run missing
mage partitions <project> <pipeline> --run 2026-11-01,2026-11-02
mage partitions <project> <pipeline> --accept-code stale # a change that doesn't change results
```

## Backfills

A run per date from `--start` to `--end`, every `--every`; each run's `execution_date` is its
date, and blocks also get `interval_start_datetime` and `interval_end_datetime`:

```bash
mage backfills create <project> <pipeline> --name january --start 2026-01-01 --end 2026-01-31 --every "1 day"
mage backfills run <project> january
mage backfills list <project>
mage backfills cancel <project> january
```

`create` says how many runs it makes; `--run` starts them at once. The server's scheduler
runs them.

## Before running history

1. **Check the pipeline is idempotent for one period**: run it twice for the same day and
   compare the destination.
2. **Start small**: a few periods, then the rest.
3. **Limit concurrency** so a backfill doesn't flood the source or warehouse:
   `concurrency_config.pipeline_run_limit` on the pipeline.
4. **Watch the first runs** with `mage runs list <project> --pipeline <pipeline>`.

## Gotchas

- **A backfill of a pipeline that reads "today"** reruns today again and again: blocks must
  read the run's period (`kwargs['day']`, `execution_date`, the interval variables).
- **Changing shared code (`utils/`) makes every partition stale**, since MageML can't tell
  which blocks import it; accept the code when results don't change.
- **Hourly partitions are UTC hours**, whatever the time zone.
- **Backfill runs need the server running**; created runs stay `initial` until its scheduler
  takes them.
