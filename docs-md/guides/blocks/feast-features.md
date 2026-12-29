# Feast features

*Read and write features in a Feast feature server from Python blocks, with values kept exact.*

MageML talks to [Feast](https://feast.dev) through its feature server's REST API. Feast
itself cannot run in MageML's environment (it requires pandas below 3), so Feast runs as
its own service and blocks call it over HTTP with `FeastClient`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/diagrams/feast-flow.dark.svg">
  <img src="../../../docs/images/diagrams/feast-flow.light.svg" alt="Pipeline blocks read and push features through the Feast feature server, which uses PostgreSQL online and offline stores" />
</picture>

The client sends what Feast stores exactly. A raw request to Feast's `/push` can change
values without an error; the client prevents each of these:

| What Feast does with a raw request | What the client does |
| --- | --- |
| Rounds integers above 2**53 when their column has a NULL in the same request | Sends those rows in requests where each such column is complete or all NULL |
| Keeps the last row written for an entity, even when it is an older event | Sends rows in event-time order, so the latest event is written last |
| Reads integer timestamps as nanoseconds (epoch seconds land in 1970) | Refuses integer timestamps |
| Reads timestamps without a time zone as UTC | Refuses them unless you pass `assume_utc=True` |
| Turns an integer column with NULLs into floats when you build a pandas frame from a read | Returns Arrow-backed pandas columns, or Polars, with integers exact |

## Connect

```python
from mage_ai.feature_stores.feast import FeastClient

feast = FeastClient()  # FEAST_URL and FEAST_TOKEN from the environment
feast = FeastClient('https://feast.internal:6566', token='...', timeout=30)
```

`FEAST_TOKEN` (or `token=`) is sent as a bearer token. `verify=` takes a CA bundle path
for servers with a private certificate.

## Read online features

```python
@data_loader
def load(*args, **kwargs):
    with FeastClient() as feast:
        return feast.get_online_features(
            entities={'driver_id': [1001, 1002, 1003]},
            features=[
                'driver_hourly_stats:conv_rate',
                'driver_hourly_stats:avg_daily_trips',
            ],
        )
```

- `entities` takes a dict of columns or a frame whose columns are the entity keys.
- Use `feature_service='driver_activity'` instead of `features` to read a feature service.
- `output='polars'`, `'arrow'` or `'dict'` changes the result type; the default is pandas.
- `with_metadata=True` adds `<feature>__status` and `<feature>__event_timestamp` columns.
  A feature Feast reports as `NOT_FOUND` is NULL. Feast also reports an entity whose
  features are all NULL as `NOT_FOUND`.

Rows follow the order of the entities you send, duplicates included.

## Write features

```python
@data_exporter
def export(features, *args, **kwargs):
    with FeastClient() as feast:
        feast.push('driver_stats_push', features)
```

`push` takes a pandas, Polars or Arrow frame with the push source's columns and its
timestamp column (`event_timestamp` by default; `timestamp_column=` for another name).
Timestamps must have a time zone. It sends the rows in batches of 1,000 (`batch_size=`)
and returns the number of requests.

`write_to_online_store('driver_hourly_stats', frame)` writes to a feature view's online
store the same way.

> [!NOTE]
> The PostgreSQL offline store does not take pushes: `to='offline'` fails, and with
> `to='online_and_offline'` Feast writes the online store and then fails. To add rows to the
> offline store, write them to its table with a PostgreSQL exporter and materialize them.

## Materialize

```python
import datetime as dt

feast.materialize(
    dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc),
    dt.datetime(2025, 1, 2, tzinfo=dt.timezone.utc),
    feature_views=['driver_hourly_stats'],
)
feast.materialize_incremental(dt.datetime.now(dt.timezone.utc))
```

## Errors and retries

Connection errors, timeouts and the answers 429, 502, 503 and 504 are retried three times
(`retries=`), waiting 0.5, 1 and 2 seconds or the server's `Retry-After`. Other errors are
not retried: Feast answers most invalid requests (an unknown feature, a wrong value type)
with 500. They raise `FeastError`, which has the `route`, the `status` and Feast's `body`.

## Rust blocks

Rust blocks have the same client in `mage::feast`, with the same rules. Turn on the SDK's
`feast` feature in the project's `rust/Cargo.toml`:

```toml
mage-block = { path = ".mage/sdk", features = ["postgres", "feast"] }
```

```rust
use mage::feast::FeastClient;
use mage::prelude::*;

fn load_data() -> Result<DataFrame> {
    let feast = FeastClient::from_env()?; // FEAST_URL, FEAST_TOKEN
    let entities = df!("driver_id" => [1001i64, 1002, 1003])?;
    feast.get_online_features(&entities, &["driver_hourly_stats:conv_rate"])
}

fn export_data(features: DataFrame) -> Result<()> {
    let feast = FeastClient::from_env()?;
    feast.push("driver_stats_push", &features, "event_timestamp")?;
    Ok(())
}
```

The timestamp column must be a datetime with a time zone; `push` refuses integer and naive
timestamps with the reason. `get_online_features_service`, `write_to_online_store` and
`materialize` work as in Python.

## Training and serving parity

A model is trained on a feature service's features and served by them. `mage
feature-store` checks that what serves is what the model was trained on. It reads the
registry with Feast's own SDK, whatever `feature_store.yaml` names (a registry file, a SQL
registry, a remote one), in a Python worker that has Feast:

```bash
mage workers new feast --template feast   # once: a worker with Feast and pandas 2
```

On Python 3.14, on demand views need Feast 0.67 or newer. Older versions keep `dill` 0.3,
which can't save a function there: `feast apply` ends with `_batch_setitems() missing 1
required positional argument`. If the project stays on an older Feast, write
`requires-python = ">=3.12,<3.14"` in the worker's `pyproject.toml`.

```yaml
feature_store:
  repo: feature_repo   # the folder with feature_store.yaml, in the project
  worker: feast
```

| Command | What it says |
| --- | --- |
| `mage feature-store registry` | The project's feature views, on demand views and services, and the registry's digest |
| `mage feature-store signature driver_model --save driver_model.json` | What a model trained on the service depends on; keep the file with the model |
| `mage feature-store compare driver_model.json` | What changed since, component by component; exits with 1 when anything did |
| `mage feature-store skew driver_model --entity driver_id=1001,1002` | The service's values online against the offline store now; exits with 1 when they differ |
| `mage feature-store training-set driver_model --entities rows.parquet --out training.parquet` | A training set joined on when each feature row happened and when it was written, with the values Feast's own join would leak, and the names of the on demand features it leaves out |

A signature holds the features in their order with their types, the entity keys and their
types, and for each view its TTL, its source (name, type, timestamp columns) and whether it
serves online; for an on demand view, a hash of its transformation's code. `compare` names
each change:

```text
driver_model changed since the model was trained on it:
  feature driver_stats:rating is Float32, was Float64
  view driver_stats: its TTL changed (604800.0 to 86400.0)
  view rating_scaled: its transformation code changed
```

A change to a view the service does not read is a note, not a difference. `skew` reads the
entities' features with `get_online_features` and `get_historical_features` at this moment,
and compares them in Rust by the entity keys, as [change
previews](../pipelines/change-previews.md) compare outputs: a materialization that is
behind, a push that reached one store only, or values written by different code show as
changed rows, with the columns that differ:

```text
driver_model: online differs from offline (offline is before, online now):
  0 added, 0 removed, 1 changed (driver_stats__trips 1), 1 unchanged, by driver_id
```

### On the Feature stores page

**Feature stores** in the left navigation shows the same for the project's repository: its
feature services with their features and entity keys, each compared with the newest
signature kept in the project, the feature views with their TTLs, and forms for **Online
against offline** (entity rows as CSV) and **Training set** (an entities Parquet file and
an output path in the project). Its title says whether anything changed.

**Save signature** keeps a service's signature in `feature_signatures/<service>/`, once per
distinct signature; `mage feature-store signature driver_model --keep` does the same from a
terminal. Commit the file with the model trained on it: the page then names every change to
what the model reads, as `compare` does. Reading needs viewer access; the actions, editor
access.

### Training sets without values from the future

Feast joins a feature row to a training row by event time: the latest row that happened by
the training row's time. A correction written later for an earlier event (a backfill, a
fixed bug) still has the earlier event time, so it reaches training rows dated before it
existed, values serving could not have had then. `training-set` also requires that a row
was written by that time, from the source's `created_timestamp_column`, within the view's
TTL; the latest such row wins:

```text
Wrote 3 rows to training.parquet.
Feast's own join gives other values in 1 rows, from rows written after their time:
  driver_trips__trips: 1
```

`rows.parquet` holds the entity keys and `event_timestamp`. The rows come from each view's
offline store through Feast, and the join runs in Polars. A view without a created
timestamp column counts its rows from their event time, as Feast does, and the command says
which.

### Values older than the TTL

A view's TTL limits the training join: a training row gets no value older than the TTL
before its time. The online store has no such limit. Feast serves the latest value however
old it is (Feast 0.66 reports it as `PRESENT`), so a model can score on a value it never
trained on. Two checks show it:

- `skew` lists such entities as added: the online store has them, and the offline join as
  of now does not.

  ```text
  driver_model: online differs from offline (offline is before, online now):
    2 added, 0 removed, 0 changed, 0 unchanged, by driver_id
  ```

- `get_online_features(..., with_metadata=True)` gives each value's
  `<feature>__event_timestamp`; a block can drop the values older than the TTL.

`training-set` keeps every entity row, with NULLs where no value is within the TTL. Feast's
own join with the file offline store drops those rows, and the command (and the Feature
stores page) says how many:

```text
Wrote 2 rows to training.parquet.
Feast's own join gives the same values.
Feast's own join leaves out 1 of these rows (no value within the TTL); they are here with NULLs.
```

From Python, `mage_ai.feature_stores.parity` has `registry`, `signature`, `compare`,
`skew` and `training_set`; a training pipeline can save the signature with the model, and a release check can
compare it before the model serves.

## Exported services

Blocks that use `FeastClient` run the same way in a [pipeline
service](../../production/pipeline-services.md). Set `FEAST_URL` and `FEAST_TOKEN` in the service's
environment, or `FEAST_TOKEN` through its secrets provider.

## Running Feast

With the PostgreSQL online store, set a connection pool in `feature_store.yaml`. With the
default single connection, concurrent requests fail with 500:

```yaml
online_store:
  type: postgres
  conn_type: pool
  min_conn: 1
  max_conn: 20
```

The behaviors above were found with Feast 0.66 and are pinned by the tests in
`integration_tests/feast`; `docs/development/feast-integration.md` has the details.
