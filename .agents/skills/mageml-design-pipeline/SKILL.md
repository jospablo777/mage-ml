---
name: mageml-design-pipeline
description: Designs a pipeline from its requirements before any file is written. Use when planning a pipeline, choosing batch, stream or sync, setting block boundaries and languages, or reworking a slow or fragile one.
---

# Design a MageML pipeline

Write the design down before building: a short list of decisions, each with its reason.
Then build it with `mageml-build-pipeline` (batch), `mageml-stream-pipeline` or
`mageml-data-integration`.

## Use another skill when

| The task | Skill |
| --- | --- |
| Build the design this skill produces | `mageml-build-pipeline`, `mageml-stream-pipeline`, `mageml-data-integration` |
| Choose the tables' grain, keys and history | `mageml-data-modeling` |
| Compare pipeline shapes by their measured cost | `mageml-pipeline-topologies` |
| Pick the pattern for one problem (late data, dedup, reruns) | `mageml-data-engineering-patterns` |
| Design a system around a model | `mageml-design-ml-system` |
| Turn an existing script, notebook or DAG into a pipeline | `mageml-convert-code` |
| Judge a pipeline that already exists | `mageml-review-pipeline` |

## 1. Collect the requirements

Ask, or find out from the code and data:

| Question | Why it matters |
| --- | --- |
| Where does the data come from, how much, and does it change in place or only grow? | Full, incremental or CDC load |
| Who reads the result, where, and how fresh must it be? | Batch schedule, stream, or sync; the SLA |
| What happens if a run fails, runs twice, or is rerun for last month? | Idempotency, backfills, alerts |
| Can records arrive late or more than once? | Partitions with `close_after`, event time, dedup |
| Which rules must the data meet, and what if a row breaks one? | Contracts, quarantine, tests |
| Are there personal or secret data? | Masking, secrets, who may read |

## 2. Choose the kind of pipeline

| The need | Pipeline | Skill |
| --- | --- | --- |
| Copy tables or APIs into a destination, with little logic | Data integration (sync), incremental or CDC | `mageml-data-integration` |
| Transform on a schedule (hourly, daily), or on request | Batch (`type: python`) | `mageml-build-pipeline` |
| React within seconds to messages or database changes | Streaming | `mageml-stream-pipeline` |
| Serve a pipeline as an API or run it without MageML | An exported service | `mageml-export-service` |

## 3. Cut it into blocks

- **One block per meaningful step**, named for what it produces (`load_orders`,
  `paid_orders`, `daily_revenue`, `save_daily_revenue`), with the step's logic readable in
  the block. Not one block per line of code, not one block for everything.
- **Land raw, then transform.** A loader writes what the source gave; transformers make what
  consumers read. A bug downstream is then fixed by rerunning, not reloading.
- **One destination per exporter**, so a failure leaves each destination whole or untouched.

## 4. Choose the shape and the languages

Production runs fuse blocks in a line into one process and pass data in memory; every branch,
join and language switch is a boundary where data is stored or converted.

| You have | Shape | Why |
| --- | --- | --- |
| Steps each needing the previous one | A line | Fuses end to end |
| Independent feeds | Parallel lines | Each fuses, and they run side by side |
| Two analyses of one table that meet again | A diamond | Branches run side by side; only the join reads storage |
| Several outputs from one extract | A broadcast | Consumers run side by side; keep the shared table narrow |

- **Group blocks by language.** Each switch converts the data and starts a process (about
  0.3 s into Rust, close to a second into R). Consecutive Rust blocks compile into one
  program; consecutive R blocks share one session.
- **Give a large pipeline to Rust whole**; one Rust block between Python blocks gains
  nothing. Use R for statistics and R-only packages, as a run of R blocks. SQL where the data
  already is.
- **Keep fusion on** (the default); running block by block took 2 to 4.7 times as long.
  Turn it off for one block with `fusion: false` when it must run alone.
- Avoid a lattice (every block reads a whole layer): nothing fuses.
- The seven shapes with their measured costs and anti-patterns: `mageml-pipeline-topologies`.

## 5. Make it safe to rerun

- Decide each exporter's write: **replace** what the run owns (a table rebuilt whole, a
  partition) or **upsert by key**. Never a plain append that a retry duplicates.
- For data with time, declare **partitions** (`partitions: {key: day, daily: ...,
  close_after: 2h}`): each day is a run, reruns replace it, and backfills are partitions run
  again.
- For incremental loads, store the bookmark where a rerun can't skip or repeat rows (the
  integration's state, or the partition's dates).
- **The unit an exporter replaces is the unit you can rerun.** An exporter that replaces a
  day lets you fix one day; one that replaces the table makes every fix a full reload.
  Choose the unit from how fixes will arrive.
- **Each run reads a bounded window** (the period's start to its end), not "everything
  newer than the last row". An unbounded read grows with every missed run, and the run
  after an outage is the one that fails.
- **Bookmark on when a row was written, not on when its event happened.** A late row has an
  old event time and a new written time; a bookmark on event time never sees it.
- **A transaction makes a write whole, not safe to repeat.** A retried append inside a
  transaction still doubles the rows. Safe to repeat means replace or upsert by key.

The patterns behind these choices: `mageml-data-engineering-patterns`. The tables' grain, keys
and history: `mageml-data-modeling`.

## 6. Plan for bad data and failures

- **Tests on each block** for what the next block relies on (`mageml-test-pipeline`).
- **A data contract** where rows can break rules: fail, warn, or drop to quarantine
  (`mageml-data-quality`).
- **Retries** for transient failures (`retry_config`), **alerts** on failures and missed
  SLAs (`mageml-monitor-and-alert`), **monitors** on outputs for drift, row counts and
  freshness.
- Streams: a dead-letter sink, and event time with lateness when order matters.

## 7. Write the design down

Before building, list for the user: the pipeline type, each block (name, type, language,
what it reads and writes), the shape, each exporter's write mode and key, partitions,
triggers and their schedule, tests, contracts and monitors. Build only after it is agreed.

## Done when

| Claim | Evidence |
| --- | --- |
| Every requirement has a decision | The written design answers each question of step 1, or says who will answer it |
| Reruns are safe | Each exporter has its write mode, its key and the unit it replaces written down |
| The period is explicit | The design names the variable that carries the period (`day`, the interval variables), and no block reads "today" |
| Bad data has a place to go | Each rule of step 1 maps to a test, a contract action or a quarantine table |
| The person agreed | They confirmed the written design before any file was written |

## Gotchas

- **Don't design around `execution_date` in `mage run`**: it is the time the run starts
  there, not a period. Partitions or variables carry the period.
- **A pipeline is not a script with blocks around each function.** If most blocks are one
  line or call a helper, merge them into steps a reader understands.
- **Measure before optimizing a design**: `mage run-timeline <project> <run_id>` shows where
  a run's time goes (`mageml-optimize-pipeline`).
