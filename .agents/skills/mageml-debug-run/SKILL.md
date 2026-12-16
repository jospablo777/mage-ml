---
name: mageml-debug-run
description: Finds why a MageML pipeline run failed, was slow or gave wrong data, from the run's blocks, logs, run record and what changed since a good run, then fixes it and reruns only what is needed. Use when a run failed, a block errored or a test failed, a run is stuck or slow, results changed unexpectedly, or a user asks why a pipeline broke.
---

# Debug a MageML run

Read the evidence before changing code: which block failed, its error, and what changed
since the last good run. Then fix the cause and rerun only what failed.

## Steps

1. **Find the run.** The failed runs of a pipeline, newest first, and its 30-day picture:

   ```bash
   mage runs list <project> --pipeline <pipeline> --status failed
   mage health <project> <pipeline>
   ```

2. **Find the block.** `mage runs show` lists each block run with its status. The first
   `failed` one is the cause; `upstream_failed` blocks only waited for it.

   ```bash
   mage runs show <project> <run_id>
   ```

3. **Read the error.**
   - A triggered run (schedule, API, backfill, `mage triggers run`) keeps its log:

     ```bash
     mage logs <project> <run_id> --level error
     mage logs <project> <run_id> --block <block>
     ```

   - A `mage run` run printed to the terminal and keeps no log lines. Rerun the failed block
     alone, on the outputs its upstream blocks stored, and read the traceback:

     ```bash
     mage run <project> <pipeline> --block-uuid <block>
     ```

4. **See what changed** since a run that worked: the code of each changed file (as a diff),
   Python, MageML and package versions, variables, and which blocks' outputs differ.

   ```bash
   mage run-diff <project> <pipeline> <good_run_id> <bad_run_id>
   ```

5. **Reproduce it** with the code, variables and execution date the run used, to tell a code
   change from a data change. It runs the whole pipeline, so **exporters write again**: ask
   before reproducing a pipeline that writes to a shared destination.

   ```bash
   mage reproduce <project> <pipeline> <run_id>
   ```

6. **Fix the cause**, then rerun what failed. For a triggered run (the server must be
   running), retry it in place; for a `mage run`, run the pipeline again:

   ```bash
   mage runs retry <project> <run_id>
   mage runs retry <project> <run_id> --from-block <block>
   mage run <project> <pipeline>
   ```

Done when the rerun completes and the block's tests pass.

## Read the error by its kind

| Error | Usual cause | Where to go |
| --- | --- | --- |
| `Block <x>'s file ... is missing` | File renamed, moved or in the wrong type folder | `mageml-build-pipeline` |
| `ModuleNotFoundError` | A package missing from the block's environment | `mageml-python-dependencies` |
| `KeyError` or a missing column | The upstream output changed shape; or a list returned as several outputs | Compare with `run-diff`; `mageml-python-blocks` |
| `AssertionError` in a `@test` | The data broke a rule the block checks | Read the message; find the bad rows in the output |
| Connection refused, timeout, authentication | Database or API unreachable, credentials, TLS | `mageml-connect-data` |
| `database is locked`, metadata errors | The metadata database is busy or on a network drive | `mageml-troubleshoot` |
| The process died, "may run out of memory" | The block holds too much data at once | `mageml-optimize-pipeline` |
| `upstream_failed` everywhere | One failed block upstream | Step 2 |

A run that is slow, not failing: `mage run-timeline <project> <run_id>` shows how long each
block waited, queued and ran.

## Wrong data, not an error

1. Find the first block whose output is wrong: open the outputs in the editor or ColumnAtlas
   (`mageml-analyze-data`), block by block from the start.
2. `mage run-diff` between a run with right results and this one shows changed code,
   variables and packages.
3. Add a `@test` to that block that fails on the bad data, then fix the block until it passes
   (`mageml-test-pipeline`).

## Gotchas

- **Fix the first failed block.** Downstream blocks marked `upstream_failed` never ran; their
  code is not the problem.
- **`--block-uuid` uses the stored upstream outputs** of the last run. If an upstream block
  changed since, run the pipeline instead.
- **`mage runs retry` and `mage triggers run` need the server running** (`mage start`): its
  scheduler executes the runs. Without it they stay `initial`.
- **Don't widen a test to make it pass.** A failing `@test` reports bad data; fix the data or
  the block that made it, or ask the user whether the rule changed.
- A run stuck in `running` with no progress: `mage status <project>` shows whether the
  server and its scheduler are alive.
