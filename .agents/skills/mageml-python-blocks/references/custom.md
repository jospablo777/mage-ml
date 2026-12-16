# Custom blocks (Python)

A custom block (`@custom`, folder `custom/`) runs any code: call an API with the previous
block's result, train a model, send a report. It takes upstream outputs like a transformer
and may return a value for the blocks after it.

```python
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom


@custom
def refresh_dashboard_cache(revenue, *args, **kwargs):
    """Tells the dashboard service which days changed, so it reloads only those."""
    import requests

    days = sorted(revenue['day'].astype(str).unique())
    response = requests.post('https://dash.example.com/refresh', json={'days': days},
                             timeout=60)
    response.raise_for_status()
    return {'refreshed_days': days}
```

Prefer the specific type when the step is a load, a transform or an export: the type tells
the reader (and the UI) what the block does. Its file is in `custom/` (singular), not
`customs/`.
