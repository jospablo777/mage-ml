# Dynamic blocks (Python)

A dynamic block fans out: each item of its output runs a copy of its downstream blocks.
Mark it with `configuration: {dynamic: true}` in `metadata.yaml`. A downstream block marked
`reduce_output: true` collects the copies' outputs into one list for the blocks after it.

```python
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def list_stores(*args, **kwargs):
    """One item per store; the blocks after this run once for each."""
    stores = [{'store_id': 7, 'city': 'Lima'}, {'store_id': 9, 'city': 'Quito'}]
    metadata = [{'block_uuid': f"store_{s['store_id']}"} for s in stores]
    return [stores, metadata]
```

- The return value is `[items, metadata]`: a list of the items, each passed alone to the
  downstream copies, and a list of the same length with a `block_uuid` suffix per copy. The
  metadata list is optional.
- A downstream block gets one item as its argument; its copies run in parallel and fail and
  retry one by one.
- An empty item list creates no copies; the run completes, and a block after a
  `reduce_output` block receives an empty list.
- Dynamic blocks and their children run as their own stages (never fused), and `mage run`
  cannot apply trigger rules or conditions in their pipeline.
- Use it for independent units (one per store, per file, per customer). Don't fan out over
  thousands of items with tiny work each: a single transformer over a table is faster.
