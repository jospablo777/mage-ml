---
name: mageml-control-flow
description: Branches, waits, fans out and chains pipelines with conditionals, trigger rules, sensors and dynamic blocks. Use when a block should run only sometimes, wait for something, run per item, or start another pipeline.
---

# Branch, wait, fan out and chain

| Need | Use |
| --- | --- |
| Run a block only when something holds | A conditional block attached to it |
| Join after branches, or clean up after a failure | A trigger rule on the joining block |
| Turn a block off for now | `disabled: true` |
| Wait for another pipeline or an outside event | A sensor block |
| Run a step once per item of a list | A dynamic block |
| Do something when a block succeeds or fails | A callback block |
| Wait for a person | An approval step (`mageml-human-review`) |
| Start another pipeline | An after-run trigger (`mageml-triggers`) or `trigger_pipeline` in a block |

## Use another skill when

| The task | Skill |
| --- | --- |
| Start a pipeline on a schedule, from an API, or after another pipeline | `mageml-triggers` |
| A person must approve before a block runs | `mageml-human-review` |
| Retries, timeouts, how many blocks or runs at once | `mageml-configure-pipeline` |
| One period per run, or rerunning history | `mageml-backfills-and-partitions` |
| The values a condition reads | `mageml-variables` |
| The shape of the pipeline and what each shape costs | `mageml-pipeline-topologies` |

## Branches and a join

```yaml
# pipelines/route_orders/metadata.yaml
blocks:
- {uuid: load_orders_count, type: data_loader, language: python}
- {uuid: refresh_full, type: transformer, language: python, upstream_blocks: [load_orders_count]}
- {uuid: refresh_incremental, type: transformer, language: python, upstream_blocks: [load_orders_count]}
- uuid: publish
  type: data_exporter
  language: python
  upstream_blocks: [refresh_full, refresh_incremental]
  configuration:
    trigger_rule: none_failed_min_one_success   # runs after whichever branch ran
conditionals:
- {uuid: is_first_of_month, type: conditional, language: python, upstream_blocks: [refresh_full]}
- {uuid: is_not_first_of_month, type: conditional, language: python, upstream_blocks: [refresh_incremental]}
```

```python
# conditionals/is_first_of_month.py
@condition
def is_first_of_month(*args, **kwargs) -> bool:
    return str(kwargs['day']).endswith('-01')
```

```python
# data_exporters/publish.py
@data_exporter
def publish(full, incremental, **kwargs):
    """Runs after whichever refresh ran; the skipped one arrives as None."""
    ran = full or incremental
    print(f"published {ran['mode']}")
```

- A conditional's `upstream_blocks` are the blocks it guards; it gets their inputs and the
  run's variables. `False` skips the block and everything after it (`condition_failed`);
  the run still completes.
- Conditions also work in R (`#* @condition`) and Rust (`fn condition(...)`).
- `mage run <project> route_orders --var day=2026-02-01` applies conditions, trigger rules
  and disabled blocks as triggered runs do.

## Trigger rules

| `trigger_rule` | The block runs when |
| --- | --- |
| `all_success` (default) | Every upstream block completed |
| `none_failed_min_one_success` | None failed and at least one completed: the join after branches |
| `all_done` | Every upstream block finished, however: cleanup and alerts after a failure |

Skipped or failed upstream blocks give `None` as their input. A failed block still fails
the run.

## Wait, fan out, react

- **Sensor**: a block decorated `@sensor` that returns `True` when it may go on; MageML
  checks it every 60 seconds. `check_status('<pipeline>', kwargs['execution_date'],
  block_uuid=..., hours=24)` from `mage_ai.orchestration.run_status_checker` waits for
  another pipeline's run. Prefer an after-run trigger when the other pipeline is yours.
- **Dynamic block**: a block that returns a list (and the metadata list) runs each
  downstream block once per item; set it with **Set block as dynamic** or `dynamic: true`
  in its `configuration`. Its children's outputs can be reduced into one.
- **Callback**: `@callback('success')`, `@callback('failure')`, `@callback('cancelled')`
  functions attached to blocks; they get the parent's data and the run's kwargs. Use them
  for alerts, not for work the pipeline depends on.
- **`trigger_pipeline('<pipeline>', variables={...}, check_status=True,
  error_on_failure=True)`** in a block starts another pipeline and, with those flags, waits
  and fails when it fails.

## Where they don't apply

| Where | What it refuses or skips |
| --- | --- |
| `mage run` | Pipelines with dynamic, data integration or replicated blocks, or callbacks: it runs every block and says so |
| Change previews | Exporters, sensors and dynamic blocks never run |
| Exported services | Sensors and dynamic blocks; conditionals work |
| Trigger rules | Not on dynamic, replicated or data integration blocks, or blocks after a dynamic block |

## Done when

| Claim | Evidence |
| --- | --- |
| Each branch runs when it should | `mage run` once per branch (a variable value for each): the taken branch's blocks ran and the other's show `condition_failed` |
| The join runs after either branch | The joining block ran in both runs and handled the `None` input |
| A wait ends | The sensor has a `timeout`, and a run where the condition never holds fails instead of waiting forever |
| The run mode supports it | The pipeline has nothing the table "Where they don't apply" excludes for how it will run |
| A triggered run agrees | `mage triggers run`, then `mage runs show <project> <run_id>` lists the same block statuses |

## Gotchas

- **A condition reads run variables, not globals**: a date in a global variable makes every
  run take the same branch (`mageml-variables`).
- **Two conditions that can both be false** skip the join too, unless its rule is
  `all_done`.
- **A sensor holds a worker while it waits**; give it a timeout (`mageml-configure-pipeline`).
- **A disabled block skips its downstream blocks** as a false condition does.
