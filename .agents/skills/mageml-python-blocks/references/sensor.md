# Sensor blocks (Python)

A sensor (`@sensor`, folder `sensors/`) waits: MageML calls its function about every 60
seconds until it returns `True`, and the blocks after it start only then. Use it for "the
upstream table has today's partition", "the file arrived", "the other pipeline finished".

```python
from mage_ai.orchestration.run_status_checker import check_status

if 'sensor' not in globals():
    from mage_ai.data_preparation.decorators import sensor


@sensor
def orders_pipeline_finished(*args, **kwargs) -> bool:
    """True once the orders pipeline completed for this run's date."""
    return check_status('load_orders', kwargs['execution_date'], hours=24)
```

- `check_status(pipeline_uuid, execution_date, block_uuid=None, hours=24)` is True when that
  pipeline (or one of its blocks) completed within `hours` before `execution_date`.
- A query sensor loads with a `mage_ai.io` class and returns whether the result is ready
  (for example, not empty).
- The function must be cheap and return a bool; it runs many times.
- `kwargs['execution_date']` is the schedule's date in triggered runs and the run's start
  under `mage run`; `--skip-sensors` skips sensors there.
- A sensor always runs as its own stage, never fused with other blocks.
