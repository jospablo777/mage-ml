---
name: mageml-repair-data
description: Repairs bad or missing data in a destination by rerunning blocks, periods, partitions and dead letters. Use when a destination has wrong, missing or duplicated rows, after fixing a bug.
---

# Repair data that went wrong

First stop the damage (fix the code, turn the trigger off if it keeps writing), then find
which periods are affected, then rerun them. Reruns are only safe when the exporters are
rerun-safe (`mageml-export-data`); check that before repairing anything.

## Find what is affected

| Question | Evidence |
| --- | --- |
| Which runs wrote bad data? | `mage runs list <project>`, `mage run-diff` between a good and a bad run (code, variables, data) |
| Which periods are wrong? | Counts and sums per period in the destination against the source (`mageml-data-correctness`) |
| Which partitions are stale or failed? | `mage partitions <project> <pipeline> --state stale` (or `failed`, `missing`) |
| Which rows were refused? | The quarantine files and dead letters (below) |

## Rerun

| Damage | Repair |
| --- | --- |
| One run failed partway | `mage runs retry <project> <run_id>`: its blocks that didn't complete |
| A block's logic was wrong in one run | `mage runs retry <project> <run_id> --from-block <block>`: that block and everything after |
| Several days are wrong | `mage backfills create <project> <pipeline> --name repair-jan --start 2026-01-01 --end 2026-01-31 --var ... --run` |
| A partitioned pipeline's code changed | `mage partitions <project> <pipeline> --run stale`; `--accept-code` marks partitions done without running when the change doesn't affect their data |
| A stream rejected messages | Dead letters: open as sample, fix, **Replay to** the source (`mageml-operate-stream`) |
| A contract dropped rows | Load the quarantined rows again once fixed (below) |

`mage run <project> <pipeline> --var day=<day>` reruns one period from the command line;
a backfill does many, through the scheduler, with progress (`mage backfills list`).

## Quarantined rows

A contract with `drop` rules writes the rows it refused to Parquet under the data folder's
`.quarantine/`, each with a `_broken_rules` column; the contract report (`.contract_reports/`)
names the file. Read them, fix the source or the rule, then load them through the pipeline
again, for example as a one-off run whose loader reads that file.

## Gotchas

- **Rerunning an `append` exporter duplicates**: fix the exporter first (delete the period
  in the same transaction, or upsert), then repair.
- **Downstream pipelines read the bad data too**: rerun them for the same periods, in
  dependency order (the **Dependencies** page; after-run triggers chain them).
- **Models trained on bad data** need retraining and their release checks again
  (`mageml-release-model`).
- **Tell the readers**: a dataset's page shows its state; say which periods changed and when.
