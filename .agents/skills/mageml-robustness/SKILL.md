---
name: mageml-robustness
description: Makes a pipeline survive failures with a guard for each failure mode, and tests each guard by forcing it. Use when a pipeline must run unattended, after an incident, or before production, to choose retries, checks and stops.
---

# Make a pipeline survive failures

Each thing that can go wrong gets a guard, and each guard is tested by making that thing
happen. A guard either recovers (retry, resume) or stops the run loudly before bad data
spreads; it never hides a failure as an empty result.

## Use another skill when

| The task | Skill |
| --- | --- |
| Set the retries, timeouts and limits themselves | `mageml-configure-pipeline` |
| A run already failed | `mageml-debug-run` |
| Rules on rows, quarantine, monitors | `mageml-data-quality` |
| A person approves before a block runs | `mageml-human-review` |
| Alerts and who gets them | `mageml-monitor-and-alert` |
| A stream's failures (lag, repeats, dead letters) | `mageml-operate-stream` |
| Check the whole pipeline before production | `mageml-review-pipeline` |

## Failure modes and their guards

| Failure | Guard in MageML | Where |
| --- | --- | --- |
| A source is down or slow for a while | `retry_config` with backoff; client retries on 429 and 5xx | `mageml-configure-pipeline`, `mageml-apis` |
| An error that stays (a file not published, a revoked key) | `never_retry` in `retry_config`, or `StopRetrying` in the block, so it fails at once | `mageml-configure-pipeline` |
| A call never returns | A `timeout` on the block, and `timeout=` on every request | `mageml-configure-pipeline` |
| A long block dies halfway | Checkpoints: `kwargs['checkpoint'].save(...)` and resume on the next attempt | `mageml-configure-pipeline` |
| Data arrives empty or partial | A guard block or `@test` that compares volume with recent runs; a monitor | Below; `mageml-data-quality` |
| The upstream isn't ready yet | A sensor block, an after-run trigger, or partitions that wait for their data | `mageml-triggers`, `mageml-backfills-and-partitions` |
| The schema changed | A data contract (`fail`), checked before export; typed loads | `mageml-data-quality`, `mageml-data-types` |
| Some rows are bad | Contract rules with `drop` and quarantine; dead letters in streams | `mageml-data-quality`, `mageml-stream-pipeline` |
| A retry writes twice | Rerun-safe writes: delete the period and write it in one transaction, or upsert | `mageml-export-data` |
| Readers see half a write | Atomic file writes (temporary file, rename); one transaction per table write | `mageml-export-data` |
| Memory runs out | Declared memory so the scheduler waits; scans instead of whole tables | `mageml-configure-pipeline`, `mageml-optimize-pipeline` |
| Runs pile up or fight for a database | `concurrency_config`, shared limits; `lock_timeout` on database sessions | `mageml-configure-pipeline` |
| A bad change reaches production | `mage preview`, golden runs, an approval step before irreversible blocks, promotion | `mageml-test-pipeline`, below |
| Nobody notices | Failure callbacks and the pipeline's notifications; monitors | `mageml-data-quality` |

## A guard block

A guard is a block whose logic reads plainly and fails with a message that says what to
do. Put it between the load and the writes:

```python
@transformer
def check_orders_volume(orders, **kwargs):
    """Stops the run when the day has far fewer orders than usual, before any write."""
    expected = kwargs.get('expected_orders', 1000)   # a run variable, typed in metadata.yaml
    if len(orders) < expected * 0.5:
        raise ValueError(
            f"{kwargs['day']} has {len(orders)} orders, under half of the usual {expected}. "
            'Check the source before rerunning; nothing was written.'
        )
    return orders
```

- Fail, don't skip: an exception fails the run and its alerts fire; returning an empty
  frame looks like a quiet day.
- Compare with what is usual (a recent average, the same weekday), not with a constant
  that goes stale.
- One check per guard, named for it, so the failing block says which check failed.

## Approval before what can't be undone

```yaml
blocks:
- uuid: publish_prices
  configuration:
    approval:
      message: Publish the new prices?
      timeout: 24h
      on_timeout: reject
```

The run waits at that block; `mage approvals <project>` lists the waiting ones and
`mage approve <project> <block_run_id>` (or `--reject`) decides.

## Test each guard by forcing its failure

| Guard | Force it | Expect |
| --- | --- | --- |
| Retries | Point the source at an address that answers 503 twice (or stop it for a minute) | The block's attempts in `mage logs`, then success |
| Timeout | A source that sleeps longer than the timeout | The block fails at the timeout, not later |
| Checkpoint | Cancel the run halfway (`mage runs cancel`), then `mage runs retry` it | It resumes at the saved step; no page loaded twice |
| Volume guard | Run a day with a fraction of the rows | The run fails at the guard; nothing written downstream |
| Contract | A row that breaks a rule | `fail`: the run stops; `drop`: the row is in quarantine |
| Rerun-safe write | Run the same day twice | Destination counts unchanged |
| Atomic write | A writer that raises midway | The previous file or rows are intact |

Keep these as tests: `@test` checks in the blocks, and pytest tests that run the pipeline
with a broken input (`mageml-test-pipeline`). A guard that was never seen failing is not
known to work.

## Done when

| Claim | Evidence |
| --- | --- |
| Each failure that can happen has a guard | Every row of the failure table is answered for this pipeline: a guard, or a written reason it can't happen |
| Each guard was seen working | Every guard was forced once (the table above), and the result was the expected one |
| A failure is loud | A forced failure fails the run and its alert arrives |
| A rerun is safe | The same period run twice leaves the destination's counts unchanged |
| The forced cases stay | Each is kept as a `@test` or a pytest test |

## Gotchas

- **Retries hide nothing and fix nothing for bad data**: retry only what can pass later
  (network, locks); a bad row fails the same way three times.
- **`try`/`except` around a whole block** turns failures into wrong results; catch the
  one error you can handle, where it happens.
- **A timeout without a retry** leaves the run failed; with a retry, make sure the block is
  rerun-safe first.
- **Alerts need a channel**: check that the project's notifications reach someone, by
  failing a test run on purpose.
