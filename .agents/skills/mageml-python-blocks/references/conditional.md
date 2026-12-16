# Conditional blocks (Python)

A conditional (`@condition`, folder `conditionals/`) decides whether the blocks it is attached
to run. It is listed under `conditionals:` in `metadata.yaml`, and its `upstream_blocks` name
the blocks it gates (see `mageml-build-pipeline`, references/metadata-keys.md). When it
returns `False`, the gated block and every block after it are skipped as `condition_failed`;
the run still completes.

```python
if 'condition' not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def only_when_new_orders(orders, *args, **kwargs) -> bool:
    """Runs the export only if the load found orders."""
    return len(orders) > 0
```

- Its positional arguments are those of the block it gates: that block's upstream outputs.
- One conditional can gate several blocks; a block with several conditionals runs only if
  all return `True`.
- Branches that join again need the join's `trigger_rule`, and blocks can also be disabled
  outright: `mageml-control-flow`.
