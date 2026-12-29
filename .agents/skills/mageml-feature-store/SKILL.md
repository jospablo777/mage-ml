---
name: mageml-feature-store
description: Reads and writes Feast features from MageML blocks and checks that serving matches training. Use when a pipeline reads or pushes features, builds a training set from a feature service, or checks skew between stores.
---

# Feast features

Feast runs as its own service (it needs pandas 2); MageML blocks call it with a client that
keeps values exact, and `mage feature-store compare` and `skew` check that what serves a model is what it
was trained on. Guide: [Feast features](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/feast-features.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Decide whether the model needs a feature store at all | `mageml-design-ml-system` |
| Train on the training set this skill writes | `mageml-train-model` |
| Score with the features this skill reads | `mageml-model-inference` |
| Push features from a stream as events arrive | `mageml-stream-pipeline` |
| Call a Feast endpoint the client doesn't cover (registry, Arrow Flight) | `mageml-apis` (`references/feast.md`) |

## Decide before writing

| Question | Answer |
| --- | --- |
| What time goes in a training row's `event_timestamp`? | The moment the prediction would have been made, not the moment the label arrived. Each row gets the latest feature values at or before that time, so a later time shows the model the future. |
| How old may a value be and still count? | The feature view's `ttl`. The training join gives no value older than that. Online, Feast serves the value however old it is (see Gotchas). |
| How do values reach the online store? | In batch, a block calls `materialize_incremental` on a schedule, and the online store is as stale as that schedule. From a stream, `push` each event. |
| Which features does the model read? | One feature service per model version. Its signature, kept with the model, then names exactly what that version reads. |

## Read and write from blocks

```python
from mage_ai.feature_stores.feast import FeastClient


@data_loader
def load_driver_features(drivers, **kwargs):
    """The latest features of the run's drivers, for scoring."""
    with FeastClient() as feast:           # FEAST_URL and FEAST_TOKEN from the environment
        return feast.get_online_features(
            entities={'driver_id': drivers['driver_id'].tolist()},
            feature_service='driver_activity',
            output='polars',
        )
```

| Task | Call |
| --- | --- |
| Latest values for scoring | `get_online_features(entities=..., features=[...] or feature_service=...)` |
| The same, with each value's status and time | `get_online_features(..., with_metadata=True)` adds `<feature>__status` and `<feature>__event_timestamp` |
| Write rows to a push source | `push('driver_stats_push', frame)`: timestamps with a time zone, sent in event order |
| Write a view's online store | `write_to_online_store('driver_hourly_stats', frame)` |
| Load offline rows online | `materialize(start, end, feature_views=[...])`, `materialize_incremental(end)` |
| Rust blocks | `mage::feast::FeastClient::from_env()?` with the SDK's `feast` feature |

The client refuses what Feast would store wrongly: naive or integer timestamps, and it
splits pushes so integers above 2^53 stay exact. Use it instead of raw `/push` calls.

A block that keeps the online store current, as the last block of the pipeline that writes
the offline table, on a schedule trigger (`mageml-triggers`):

```python
import datetime as dt

from mage_ai.feature_stores.feast import FeastClient


@data_exporter
def load_features_online(*args, **kwargs):
    """Loads the offline rows written since the last load into the online store."""
    with FeastClient() as feast:
        feast.materialize_incremental(dt.datetime.now(dt.timezone.utc))
```

## Training sets and parity

Set up once: a worker with Feast, and where the repository is:

```bash
mage workers new feast --template feast
```

```yaml
# metadata.yaml (the project's)
feature_store:
  repo: feature_repo      # the folder with feature_store.yaml
  worker: feast
```

Then, in this order:

| Step | Command | Success prints |
| --- | --- | --- |
| 1. Build the training set: entity keys and `event_timestamp` in, features joined as of each row's time | `mage feature-store training-set driver_activity --entities rows.parquet --out training.parquet` | `Wrote <n> rows to training.parquet.` and either `Feast's own join gives the same values.` or the count of rows where it doesn't |
| 2. Record what the model depends on, next to the model | `mage feature-store signature driver_activity --save driver_model.json` (or `--keep`) | `Saved the signature of driver_activity (<digest>) to driver_model.json.` |
| 3. Before each release: did the features change since training? | `mage feature-store compare driver_model.json` | `driver_activity is as the model was trained on it.`, or exit 1 with each difference (a type, a TTL, a source) |
| 4. Before and after release: do online and offline agree now? | `mage feature-store skew driver_activity --entity driver_id=1001,1002` | `driver_activity: online and offline agree for 2 entities.`, or exit 1 with the rows that differ |

`training-set` also requires each feature row to have been written by the training row's
time (the source's `created_timestamp_column`): a backfilled correction can't leak into
rows dated before it existed, as Feast's own join lets it. It keeps every entity row; a
row with no value in time has nulls.

In the UI: **Feature stores** shows the services, the comparison with the kept signature,
and forms for skew and training sets (`mageml-guide-ui`).

## Done when

| Claim | Evidence |
| --- | --- |
| The training set has no future values | Step 1 ran through `mage feature-store training-set`, and its rows equal the entity rows |
| The model's dependencies are recorded | The signature file is next to the model, in Git or in the model's artifacts |
| Serving reads what training read | `mage feature-store compare` exits 0 |
| The stores agree | `mage feature-store skew` exits 0 for a sample of live entities |

## The servers themselves

Every Feast server endpoint (feature server, registry REST and gRPC, offline Arrow
Flight), training rows over Flight from a pandas 3 block, and Feast's quirks:
`mageml-apis` (`references/feast.md`).

## Gotchas

- **A value older than the view's TTL is served anyway.** The training join gives nothing
  for it, so the model scores on a value it never trained on. `mage feature-store skew`
  shows such entities as `added` (online has them, the offline join as of now doesn't).
  Fix: materialize often enough that values stay inside the TTL, or read with
  `with_metadata=True` and drop values whose `__event_timestamp` is older than the TTL.
  Don't rely on `__status`: Feast 0.66 reports these values as `PRESENT`.
- **Feast's own join can drop entity rows.** With the file offline store, a row whose
  latest feature value is older than the TTL is missing from the result, not null. Count
  the rows after any call to Feast's `get_historical_features`; `training-set` keeps them.
- **The label's time as `event_timestamp` leaks the future.** Features written between the
  prediction and the label reach the row. Symptom: offline scores far above the scores
  after release. Use the prediction's time.
- **The online store is only as fresh as its last load.** After a late or failed
  materialization, `skew` shows changed rows. Alert on the pipeline that materializes
  (`mageml-monitor-and-alert`).
- **The PostgreSQL offline store takes no pushes**: write its table with an exporter, then
  materialize.
- **On Python 3.14, on demand views need Feast 0.67 or newer.** Older versions keep `dill`
  0.3, and `feast apply` ends with `_batch_setitems() missing 1 required positional
  argument`. With an older Feast, give its worker `requires-python = ">=3.12,<3.14"`.
- **Feast answers most invalid requests with 500**; `FeastError` carries the route, status
  and Feast's body. The client retries only 429, 502, 503, 504 and connection errors.
- **Keep the signature with the model** (`--save` next to the model file, or `--keep` in
  `feature_signatures/`): without it, `compare` has nothing to compare with.
- **An entity whose features are all null** comes back as `NOT_FOUND` with nulls; check
  `with_metadata=True` statuses when coverage matters.
