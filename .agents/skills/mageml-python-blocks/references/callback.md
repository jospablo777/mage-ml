# Callback blocks (Python)

A callback block (folder `callbacks/`) runs functions after the blocks it is attached to
succeed, fail or are cancelled. It is listed under `callbacks:` in `metadata.yaml`; its
`upstream_blocks` name those blocks.

```python
if 'callback' not in globals():
    from mage_ai.data_preparation.decorators import callback


@callback('success')
def log_row_count(parent_block_data, **kwargs):
    print(f"{kwargs['parent_block_uuid']} wrote {len(parent_block_data)} rows")


@callback('failure')
def alert_on_failure(parent_block_data, **kwargs):
    print(f"{kwargs['parent_block_uuid']} failed in run {kwargs['pipeline_run'].id}")
```

- `@callback('success')`, `('failure')`, `('cancelled')`; one function can take several
  statuses. `@on_success` and `@on_failure` are older names for the first two.
- The first argument is the parent block's output. Keyword arguments include
  `parent_block_uuid`, `pipeline_uuid`, `pipeline_run` and `execution_date`.
- **Pipeline callback**: a callback block attached to no block runs once per run, when it
  completes or fails, with `status`, `failed_blocks`, `error` (on failure), `pipeline_run`
  and `pipeline_uuid` as keyword arguments.
- A callback must not fail the pipeline's work: keep it to notifications and bookkeeping.
  For alerts to Slack, email and others there is built-in configuration:
  `mageml-monitor-and-alert`.
