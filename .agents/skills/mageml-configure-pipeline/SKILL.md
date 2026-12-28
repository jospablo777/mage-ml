---
name: mageml-configure-pipeline
description: Sets a pipeline's retries, timeouts, concurrency, memory, CPU and shared limits in metadata.yaml or the UI. Use when blocks should retry, a run must not overlap the last, blocks compete for memory or a warehouse, or a key's meaning is unclear.
---

# Configure a pipeline

A pipeline's behavior lives in its `metadata.yaml` (and the project's for shared limits).
The UI writes the same keys: the pipeline's **Settings**, and each block's **Block
settings**. Every key: [references/metadata-keys.md](references/metadata-keys.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| A guard for each way a pipeline can fail, tested by forcing it | `mageml-robustness` |
| More CPU, memory or a GPU than the machine has | `mageml-heavy-compute` |
| Find where a run's time goes before tuning | `mageml-optimize-pipeline` |
| Schedules and run variables | `mageml-triggers`, `mageml-variables` |
| Packages for one pipeline or block | `mageml-python-environments`, `mageml-python-workers` |
| Alerts when a run fails or is late | `mageml-monitor-and-alert` |

```yaml
# pipelines/sales_report/metadata.yaml
uuid: sales_report
type: python
retry_config:            # retries of a failed block, for every block of the pipeline
  retries: 1
  delay: 1               # seconds before the first retry; doubles with exponential_backoff
concurrency_config:
  pipeline_run_limit: 1  # a run of a trigger waits while the last one runs
blocks:
- uuid: top_products
  type: data_loader
  language: python
  timeout: 120           # seconds this block may run
  configuration:
    resources:
      memory: 1GiB       # starts when this much of the scheduler's budget is free
      cpu: 1             # and this many CPUs; its thread pools get 1 thread
```

## Retries and timeouts

- `retry_config` on a block overrides the pipeline's, which overrides the project's
  (`retry_config` in the project's `metadata.yaml`). `retries: 0` turns inherited retries off.
- Retry what fails for a while (a network call, a lock); don't retry what fails the same way
  every time (a bad query, a missing file): it only delays the failure. Name those errors in
  `never_retry: [FileNotFoundError, 404]` (types, or words in the message), or end the attempts
  from the code: `raise StopRetrying('...')` (`from mage_ai.retries import StopRetrying`),
  `stop_retrying("...")` in R, `return Err(stop_retrying("..."))` in Rust.
- `timeout` stops a block that runs longer; a stuck call should time out on its own too.
- A block that saves progress resumes on its next attempt instead of starting over:
  `kwargs['checkpoint'].save('page', page + 1)` and `.load('page', 0)` in Python,
  `checkpoint_save()` and `checkpoint_load()` in R.

## Concurrency

```yaml
concurrency_config:
  block_run_limit: 5                  # blocks of one run at once
  pipeline_run_limit: 3               # runs of one trigger at once
  pipeline_run_limit_all_triggers: 3  # runs of the pipeline at once, all triggers
  on_pipeline_run_limit_reached: wait # or skip
```

`pipeline_run_limit: 1` keeps hourly runs from overlapping when one runs long; `skip` drops
the late one instead of queueing it.

## Memory, CPUs, GPUs and shared limits

```yaml
# the project's metadata.yaml
resources:
  limits:
    warehouse: 4        # at most 4 block runs using the warehouse at once, all pipelines
  memory: 48GiB         # budget for block runs (default: 80% of the machine or container)
  cpus: 16
  gpus: [0, 1]
```

```yaml
# a block's configuration
resources:
  memory: 8GiB
  cpu: 2
  gpu: 1
  uses: [warehouse]
```

- A block run that can't start yet stays **initial** and says why: `waiting for warehouse: 4
  of 4 in use`, `waiting for memory: needs 8.0 GiB, 3.2 GiB of 48.0 GiB free`.
- A request that can never fit (more than the budget, an undeclared limit) fails at once.
- Blocks that declare nothing reserve the peak they used in their last runs plus 25% once it
  passed 512 MB (`learn_memory: false` turns it off).
- Declared amounts are what the scheduler counts, not limits on the process: set container or
  Kubernetes limits for that. Under systemd with `MemoryMax`, set `OOMPolicy=continue`.
- Blocks that declare resources run outside block fusion stages.

## Fusion and where blocks run

- Production runs fuse chains of blocks into one process (`mageml-pipeline-topologies`):
  keep it. `fusion: false` in one block's configuration runs that block alone;
  `block_fusion: 'off'` on the pipeline turns fusion off everywhere and costs 2 to 4.7 times
  the run time.
- `executor_type` (`k8s`, `ecs`, `gcp_cloud_run`, `azure_container_instance`) runs a pipeline
  or a block elsewhere (`mageml-heavy-compute`).
- Python packages per pipeline or block: `mageml-python-environments`, `mageml-python-workers`.

## Check it

```bash
mage pipelines validate <project> <pipeline>
mage pipelines show <project> <pipeline>      # retries in effect and where each is set, block timeouts
mage run-timeline <project> <run_id>          # how long each block waited, queued and ran
```

## Done when

| Claim | Evidence |
| --- | --- |
| The settings are read | `mage pipelines show <project> <pipeline>` lists the retries in effect, where each is set, and the block timeouts |
| A retry happens | A block made to fail once passes on its second attempt: `mage run` prints `failed (attempt 1 of 2)` and ends completed; in a triggered run `mage runs show <project> <run_id>` shows the attempt |
| Runs don't overlap | With `pipeline_run_limit: 1`, a second triggered run stays `initial` while the first runs |
| Resources are counted | A block waiting for memory or a limit says so in its status (`waiting for ...`) |
| The time is known | `mage run-timeline <project> <run_id>` shows each block's wait, queue and run time |

## Gotchas

- **`mage run` retries as `retry_config` says** (since 0.9.3; it made one attempt before).
  `mage run --no-retry` makes one attempt per block, to see a flaky block fail.
- **`mage pipelines validate` checks wiring and code, not these keys**: `timeout` and
  `retry_config` go on the block (or pipeline), `resources` under a block's `configuration`,
  project limits in the project's `metadata.yaml`.
- **Notebook runs ignore resources**; only triggered runs wait for them.
- **Retries multiply time**: 3 retries with exponential backoff from 5 s add 35 s before the
  failure shows. Keep retries low on blocks that fail for good. After a run that needed them,
  `mage run` and `mage runs show` print the attempts and the seconds lost.
