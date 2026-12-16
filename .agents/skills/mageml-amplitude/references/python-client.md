# The Amplitude client in Python blocks

`mage_ai.io.amplitude.Amplitude` reads every Amplitude API MageML supports and sends events
and user properties. The **Amplitude** templates (Data loader and Data exporter, under APIs)
start from it.

## A loader, a transformer and an exporter

```python
from datetime import timedelta
from os import path

from mage_ai.data_preparation.repo_manager import get_repo_path
from mage_ai.io.amplitude import Amplitude
from mage_ai.io.config import ConfigFileLoader

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def load_events(*args, **kwargs):
    # The last 7 days of events, up to the newest hour Amplitude has finished,
    # with event and user properties as columns.
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    amplitude = Amplitude.with_config(config)
    return amplitude.load_events(
        kwargs['execution_date'] - timedelta(days=7),
        polars=True,
        expand_properties=True,
    )


@test
def test_events_have_their_uuid(output, *args) -> None:
    missing = output['uuid'].null_count()
    assert missing == 0, f'{missing} events have no uuid, the key Amplitude dedupes on'


@test
def test_events_are_unique(output, *args) -> None:
    repeated = output.height - output['uuid'].n_unique()
    assert repeated == 0, f'{repeated} events appear more than once'
```

```python
import polars as pl

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer


@transformer
def user_features(events: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    # One row per signed-in listener: plays, skips, purchases, revenue, current plan.
    is_type = lambda name: pl.col('event_type') == name  # noqa: E731
    return (
        events
        .filter(pl.col('user_id').is_not_null())
        .group_by('user_id')
        .agg(
            plays=is_type('Play Song').sum(),
            skips=is_type('Skip Song').sum(),
            purchases=is_type('Purchase').sum(),
            revenue=pl.when(is_type('Purchase'))
            .then(pl.col('event_properties.price') * pl.col('event_properties.quantity'))
            .otherwise(0)
            .sum(),
            plan=pl.col('user_properties.plan').sort_by('event_time').last(),
        )
        .with_columns(skip_rate=pl.col('skips') / (pl.col('plays') + pl.col('skips')))
    )


@test
def test_one_row_per_user(output, *args) -> None:
    repeated = output.height - output['user_id'].n_unique()
    assert repeated == 0, f'{repeated} users have more than one row'
```

```python
from os import path

from mage_ai.data_preparation.repo_manager import get_repo_path
from mage_ai.io.amplitude import Amplitude
from mage_ai.io.config import ConfigFileLoader

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def send_features(features, *args, **kwargs):
    # Each listener's plan, skip rate and revenue as user properties, to segment on.
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    amplitude = Amplitude.with_config(config)
    sent = amplitude.set_user_properties(
        features.select('user_id', 'plan', 'skip_rate', 'revenue'),
    )
    print(f'{sent} listeners updated in Amplitude')
```

`kwargs['execution_date']` is the schedule's time in triggered runs and the start of the run
in `mage run` and the editor (UTC).

## Reading

| Method | Returns |
| --- | --- |
| `load_events(start, end=None, event_types=None, expand_properties=False, polars=False)` | One row per event received from `start` to `end` (whole UTC hours, both included; `end` defaults to the newest finished hour) |
| `iter_events(start, end=None, event_types=None)` | The same events one at a time, for ranges too large for memory |
| `active_users(start, end, interval=1, new=False)` | `date`, `segment`, `value`: active (or new) users per day; `interval` 7 or 30 for weeks or months |
| `average_session_length(start, end)`, `sessions_per_user(start, end)` | Session metrics per day |
| `event_totals(event_type, start, end, metric='totals', group_by=None)` | One event per day: `totals`, `uniques`, `average` or `pct_dau`; `group_by` a user property (`country`, or `gp:plan` for a custom one), each value a `segment` |
| `event_types()`, `event_properties(event_type=None)`, `user_properties()` | The tracking plan |
| `annotations()`, `cohorts()` | Chart annotations; behavioral cohorts with `id`, `name`, `size` |
| `cohort_members(cohort_id, properties=False)` | A cohort's users (`amplitude_id`, `user_id`, and their properties) |
| `test_connection()` | Raises unless the keys and region work |

Every method takes `polars=True`. Dates are UTC datetimes or `YYYY-MM-DD` strings.

**Event columns** (Polars types): `uuid` (text, the key), `event_type`, `user_id`,
`device_id`, `amplitude_id` (Int64), `session_id` (Int64), `event_time`,
`server_upload_time`, `client_event_time` (zoned UTC datetimes), `country`, `city`,
`platform`, `$insert_id`, and the objects `event_properties`, `user_properties`, `data`,
`groups`. With `expand_properties=True` the objects become columns such as
`event_properties.price` and `user_properties.plan`, typed from their values.

## Sending

| Method | Sends |
| --- | --- |
| `send_events(rows, event_type=None, key_columns=None, columns=None, min_id_length=None)` | Each row as an event. Needs `user_id` or `device_id`, and `event_type` (a column or the argument). `time` is a datetime, ISO text or epoch seconds or milliseconds. Amplitude's event fields (`session_id`, `country`, `platform`, `revenue`, `price`, `quantity`, ...) are sent as fields; other columns become event properties. `key_columns` make the `insert_id`; `columns` maps fields to your columns: `{'user_id': 'customer_id', 'time': 'ordered_at'}` |
| `set_user_properties(rows, columns=None, min_id_length=None)` | Each row's other columns as its user's properties. A `user_properties` column of operations (`{'$add': {'purchases': 1}}`) is sent as it is |
| `export(rows, user_properties=False, ...)` | One of the two |

`rows` is a pandas or Polars frame or a list of dicts. Requests carry up to 2,000 events;
both return how many were sent. Sending needs no secret key.
