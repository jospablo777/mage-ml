---
name: mageml-debug-run
description: Finds why a run failed, hung, was slow or gave wrong data, then fixes and reruns it. Use when a run or a block's test failed, a run is stuck, or results changed unexpectedly.
---

# Debug a MageML run

Read the evidence before changing code: which block failed, its error, and what changed
since the last good run. Then fix the cause and rerun only what failed.

## Use another skill when

| The task | Skill |
| --- | --- |
| MageML itself is broken (server, editor, scheduler, database) | `mageml-troubleshoot` |
| Several things are broken and you need the order to fix them | `mageml-triage-project` |
| The run works but is slow or uses too much memory | `mageml-optimize-pipeline` |
| The destination already holds wrong rows | `mageml-repair-data` |
| A stream lags, repeats or drops messages | `mageml-operate-stream` |
| An exported service's run failed | `mageml-operate-service` |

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

   - A `mage run` run printed its log to the terminal and keeps no log lines; its record
     keeps each failed block's error (the block's own frames and the exception):

     ```bash
     mage runs show <project> <run_id>
     ```

     For the whole log, rerun the failed block alone, on the outputs its upstream blocks
     stored:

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

   Reading `run-diff` and `reproduce` results, and their limits:
   [references/reproduce.md](references/reproduce.md).

6. **Fix the cause**, then rerun what failed. For a triggered run (the server must be
   running), retry it in place; for a `mage run`, run the pipeline again:

   ```bash
   mage runs retry <project> <run_id>
   mage runs retry <project> <run_id> --from-block <block>
   mage run <project> <pipeline>
   ```

## Done when

| Claim | Evidence |
| --- | --- |
| The cause is known, not guessed | You can name the first failed block and quote its error line |
| The fix holds | The rerun completes: `mage runs show <project> <run_id>` shows every block `completed`, or `mage run` exits 0 |
| The data is right | The block's tests pass, and `mage outputs show` of the fixed block has the expected rows |
| It can't come back unseen | A `@test` or a contract now fails on the input that caused it |
| The destination is whole | Rows a failed or repeated run left behind are checked (`mageml-repair-data`) |

## Read the error by its kind

| Error | Usual cause | Where to go |
| --- | --- | --- |
| `Block <x>'s file ... is missing` | File renamed, moved or in the wrong type folder | `mageml-build-pipeline` |
| `ModuleNotFoundError` | A package missing from the block's environment | `mageml-python-environments` |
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

- **A block that ran twice says so.** `mage runs show <id>` prints "ran again after attempt N
  had finished its code" (JSON: `ran_again_after_attempt`) when a worker stopped or the
  metadata database went away after the block's code finished: what it wrote outside
  MageML may be there twice. A retry you asked for is not reported.
- **Fix the first failed block.** Downstream blocks marked `upstream_failed` never ran; their
  code is not the problem.
- **A misspelled `--var` changes nothing.** `mage run` warns when the pipeline declares
  variables and has none of that name, and suggests the closest one; read the first lines.
- **`--block-uuid` uses the stored upstream outputs** of the last run. If an upstream block
  changed since, run the pipeline instead.
- **`mage runs retry` and `mage triggers run` need the server running** (`mage start`): its
  scheduler executes the runs. Without it they stay `initial`.
- **Don't widen a test to make it pass.** A failing `@test` reports bad data; fix the data or
  the block that made it, or ask the user whether the rule changed.
- A run stuck in `running` with no progress: `mage status <project>` shows whether the
  server and its scheduler are alive.
