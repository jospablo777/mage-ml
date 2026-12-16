# Data loader blocks (Python)

A data loader reads from outside the pipeline: a database, files, an API, object storage. It
has no upstream blocks, so its function takes only `*args, **kwargs`.

```python
import pandas as pd
import requests

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_yesterdays_orders(*args, **kwargs):
    """Yesterday's orders from the shop's API, one row per order line."""
    day = kwargs.get('day') or (pd.Timestamp.today() - pd.Timedelta(days=1)).date().isoformat()
    response = requests.get('https://api.example.com/orders', params={'day': day}, timeout=60)
    response.raise_for_status()
    return pd.DataFrame(response.json()['orders'])


@test
def test_every_order_has_an_id(output, *args) -> None:
    missing = int(output['order_id'].isna().sum())
    assert missing == 0, f'{missing} of {len(output)} orders from the API have no order_id'
```

- **Load only what this run needs.** Filter by the run's date or a watermark in the query or
  request, not after loading everything. `execution_date` is the schedule's date in
  triggered runs and the run's start in `mage run`; a variable (`kwargs.get('day')`) with a
  default lets any run name its period.
- **Databases and storage** through `mage_ai.io` classes and an `io_config.yaml` profile
  (SKILL.md shows the pattern; `mageml-connect-data` has every connector). `load()` stops at
  10,000,000 rows unless you pass `limit=`.
- **APIs**: set a `timeout`, call `raise_for_status()`, follow pagination until the last page,
  and read tokens with `get_secret_value()`.
- **Files in the project**: build paths from `get_repo_path()` (`mage_ai.settings.repo`), not
  the working folder, which differs between the editor, `mage run` and triggers.
- **Many sources of one kind** (one per customer, per file): make the loader dynamic
  ([dynamic.md](dynamic.md)) instead of looping and concatenating, so each one fails and
  retries alone.
