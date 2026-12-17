---
name: mageml-feature-store
description: Reads and writes Feast features from MageML blocks and checks that serving matches training. Use when a pipeline reads or pushes features, builds a training set from a feature service, or checks skew between stores.
---

# Feast features

Feast runs as its own service (it needs pandas 2); MageML blocks call it with a client that
keeps values exact, and `mage feature-store compare` and `skew` check that what serves a model is what it
was trained on. Guide: [Feast features](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/feast-features.md).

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
| Write rows to a push source | `push('driver_stats_push', frame)`: timestamps with a time zone, sent in event order |
| Write a view's online store | `write_to_online_store('driver_hourly_stats', frame)` |
| Load offline rows online | `materialize(start, end, feature_views=[...])`, `materialize_incremental(end)` |
| Rust blocks | `mage::feast::FeastClient::from_env()?` with the SDK's `feast` feature |

The client refuses what Feast would store wrongly: naive or integer timestamps, and it
splits pushes so integers above 2^53 stay exact. Use it instead of raw `/push` calls.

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

| Step | Command |
| --- | --- |
| A training set without values written after each row's time | `mage feature-store training-set driver_activity --entities rows.parquet --out training.parquet` |
| Record what the model depends on, next to the model | `mage feature-store signature driver_activity --save driver_model.json` (or `--keep`) |
| Before serving: did the features change? | `mage feature-store compare driver_model.json` (exit 1 when anything did) |
| Online and offline agree now? | `mage feature-store skew driver_activity --entity driver_id=1001,1002` (exit 1 when they differ) |

`training-set` also requires each feature row to have been written by the training row's
time (the source's `created_timestamp_column`): a backfilled correction can't leak into
rows dated before it existed, as Feast's own join lets it.

In the UI: **Feature stores** shows the services, the comparison with the kept signature,
and forms for skew and training sets (`mageml-guide-ui`).

## The servers themselves

Every Feast server endpoint (feature server, registry REST and gRPC, offline Arrow
Flight), training rows over Flight from a pandas 3 block, and Feast's quirks:
`mageml-apis` (`references/feast.md`).

## Gotchas

- **The PostgreSQL offline store takes no pushes**: write its table with an exporter, then
  materialize.
- **Feast answers most invalid requests with 500**; `FeastError` carries the route, status
  and Feast's body. The client retries only 429, 502, 503, 504 and connection errors.
- **Keep the signature with the model** (`--save` next to the model file, or `--keep` in
  `feature_signatures/`): without it, `compare` has nothing to compare with.
- **An entity whose features are all null** comes back as `NOT_FOUND` with nulls; check
  `with_metadata=True` statuses when coverage matters.
