# metadata.yaml keys

The keys a pipeline's `metadata.yaml` takes beyond the minimal form `mageml-build-pipeline` shows. Any key not
listed keeps its default when left out.

## Pipeline keys

| Key | What it does |
| --- | --- |
| `uuid` | The pipeline's id; also its folder name. Required. |
| `type` | `python` (batch), `streaming`, `integration`, `pyspark` or `databricks`. Required. |
| `name`, `description`, `tags` | Shown in the UI and lists. Each tag up to 70 characters. |
| `blocks` | The blocks, in the shape below. |
| `callbacks`, `conditionals` | Callback and conditional blocks, same shape (see below). |
| `variables` | Values every block gets as keyword arguments; not for secrets. |
| `retry_config` | Retries of failed blocks for the whole pipeline (shape below). |
| `concurrency_config` | Limits on parallel block runs and pipeline runs (shape below). |
| `executor_type`, `executor_config` | Where blocks run: `local_python` (default), `k8s`, `ecs`, `gcp_cloud_run`, `azure_container_instance`, `pyspark`. |
| `env` | Environment variables for the pipeline's Python, R and Rust blocks: `env: {LOG_LEVEL: debug}`. Replaces the project's `env`; the shell's or container's own variables win over both. Secrets as `"{{ mage_secret_var('name') }}"`. |
| `environment` | A Python environment of the pipeline's own (see `mageml-python-environments`). |
| `block_fusion` | `'off'` runs production runs block by block instead of fused chains (see `mageml-optimize-pipeline`). |
| `keep_block_outputs` | `true` stores every block's output in a compiled chain, not only the chain's end. |
| `clean_after_success` | `true` removes the outputs of a run that completes, in `mage run` and triggered runs; a failed run keeps them. Not for a pipeline whose outputs others read (after-run pipelines, reports, datasets, global data products). |
| `run_pipeline_in_one_process` | `true` runs every block in one process or pod. |
| `cache_block_output_in_memory` | `true` keeps outputs in memory during the run. |
| `notification_config` | Messages on success or failure (see `mageml-monitor-and-alert`). |
| `settings.triggers.save_in_code_automatically` | `true` saves triggers made in the UI to `triggers.yaml`. |

## Block keys

| Key | What it does |
| --- | --- |
| `uuid` | The block's id, unique in the pipeline, and its file name. A `/` makes subfolders. Required. |
| `type` | `data_loader`, `transformer`, `data_exporter`, `custom`, `sensor`, `conditional`, `callback`, `scratchpad`, `markdown`, `dbt`. Required. |
| `language` | `python` (default), `sql`, `r`, `rust`, `markdown`, `yaml`. |
| `upstream_blocks` | The blocks whose outputs this one takes, in argument order. |
| `downstream_blocks` | Derived by MageML from `upstream_blocks`; leave it out. |
| `configuration` | Per-block settings: `dynamic`, `reduce_output`, `fusion: false`, a SQL block's profile and table, dbt and integration settings. |
| `retry_config`, `timeout` | Retries for this block; the most seconds it may run. |
| `executor_type`, `executor_config` | Run this block elsewhere than the pipeline's executor. |
| `color` | `blue`, `grey`, `pink`, `purple`, `teal` or `yellow`, for the UI. |
| `tags` | Written by MageML from the block's settings (`dynamic`, `replica`, ...); don't set by hand. |

## Retries

```yaml
retry_config:
  retries: 3              # 0 turns off retries inherited from the project
  delay: 5                # seconds before the first retry
  max_delay: 60           # longest single wait; it does not reduce the retries
  exponential_backoff: true
  never_retry: [FileNotFoundError, 404]   # error types, or words in the message, that fail at once
```

On a block, it overrides the pipeline's; on the pipeline, it overrides the project's
(`retry_config` in the project's `metadata.yaml`). In a compiled chain of Rust or R blocks, the
chain runs again as the block that failed says. Code that doesn't parse or compile isn't
retried. A block's `never_retry` replaces the pipeline's list; `[]` clears it.

## Concurrency

```yaml
concurrency_config:
  block_run_limit: 5                  # blocks of one run at once
  pipeline_run_limit: 3               # runs of one trigger at once
  pipeline_run_limit_all_triggers: 3  # runs of the pipeline at once, all triggers
  on_pipeline_run_limit_reached: wait # or skip
```

## Callbacks and conditionals

They are listed apart from `blocks`. Their `upstream_blocks` name the blocks they attach to:
a callback runs after those blocks succeed or fail; a conditional decides whether they run.

```yaml
blocks:
- {uuid: load_orders, type: data_loader, language: python}
callbacks:
- {uuid: alert_on_failure, type: callback, language: python, upstream_blocks: [load_orders]}
conditionals:
- {uuid: only_on_weekdays, type: conditional, language: python, upstream_blocks: [load_orders]}
```

Their files are in `callbacks/` and `conditionals/`. What goes in them: the language skill's
reference for the block type.

## Dynamic blocks

A block marked dynamic runs its downstream blocks once per item of its output; a block marked
`reduce_output` gathers the copies' outputs into one list for the blocks after it.

```yaml
blocks:
- uuid: list_customers
  type: data_loader
  language: python
  configuration: {dynamic: true}
- uuid: score_customer
  type: transformer
  language: python
  upstream_blocks: [list_customers]
  configuration: {reduce_output: true}
- uuid: save_scores
  type: data_exporter
  language: python
  upstream_blocks: [score_customer]
```

The output shape a dynamic block must return: `mageml-python-blocks`, reference
`dynamic.md`.
