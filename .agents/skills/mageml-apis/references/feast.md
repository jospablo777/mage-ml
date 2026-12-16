# Feast servers

Checked against Feast 0.66.0. Feast needs pandas below 3, so it runs as its own service
and MageML blocks call its servers. Every endpoint of every server:
[feast-endpoints.md](feast-endpoints.md).

## Which server for what

| Need | Server | From a MageML block |
| --- | --- | --- |
| Latest feature values for scoring | Feature server (`feast serve`, 6566) | `FeastClient().get_online_features(...)`; Rust `mage::feast` |
| Write features (push, online store) | Feature server | `FeastClient().push(...)`, `.write_to_online_store(...)` |
| Load offline rows into the online store | Feature server | `FeastClient().materialize(...)`, `.materialize_incremental(...)` |
| Point-in-time training rows | Offline server (`feast serve_offline`, Arrow Flight, 8815) | `pyarrow.flight`, below |
| What features exist (discovery, lineage) | Registry server (`feast serve_registry --rest-api`, 6572) | `requests`, below |
| Change definitions | `feast apply` in the feature repository | Not from pipelines: definitions are code, reviewed like code |

`FeastClient` (`from mage_ai.feature_stores.feast import FeastClient`, `FEAST_URL` and
`FEAST_TOKEN`) keeps values exact where Feast's raw endpoints don't: integers above 2^53,
event order, time zones. Its guide: [Feast features](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/feast-features.md).
Use it rather than raw `/push` calls.

## Training rows from the offline server

```python
import json

import pandas as pd
import pyarrow as pa
import pyarrow.flight as flight


@data_loader
def load_training_rows(labels, **kwargs):
    """Feature values as they were at each label's time: no values from the future."""
    entities = pa.Table.from_pandas(
        labels[['driver_id', 'event_timestamp']], preserve_index=False,
    )
    command = json.dumps({
        'api': 'get_historical_features',
        'project': 'mage_it',
        'feature_view_names': ['driver_hourly_stats'],
        'feature_refs': [
            'driver_hourly_stats:conv_rate',
            'driver_hourly_stats:avg_daily_trips',
        ],
        'name_aliases': [None],
        'full_feature_names': False,
    })
    client = flight.connect(kwargs.get('feast_offline_url', 'grpc+tcp://feast:8815'))
    descriptor = flight.FlightDescriptor.for_command(command)
    writer, _ = client.do_put(descriptor, entities.schema)
    writer.write_table(entities)
    writer.close()
    ticket = client.get_flight_info(descriptor).endpoints[0].ticket
    return client.do_get(ticket).read_all().to_pandas(types_mapper=pd.ArrowDtype)
```

- `event_timestamp` must have a time zone (UTC); each row gets the latest feature values
  at or before it, within the feature view's TTL.
- `feature_view_names` lists each view once; `name_aliases` has one entry per view
  (`None` for no alias).
- The PostgreSQL offline store returns `event_timestamp` without a time zone; it is UTC.
- Integers keep every digit through Arrow; `types_mapper=pd.ArrowDtype` keeps them (and
  NULLs) exact in pandas.
- With `auth` configured on the server, send the token as Flight call options; the
  servers here ran with `no_auth`, which Feast says is for local development only.

## Discover features (registry REST)

```python
registry = 'http://feast:6572/api/v1'
views = requests.get(f'{registry}/feature_views', params={'project': 'mage_it'},
                     timeout=30).json()['featureViews']
types = {
    (view['spec']['name'], feature['name']): feature['valueType']
    for view in views for feature in view['spec']['features']
}
assert types[('driver_hourly_stats', 'avg_daily_trips')] == 'INT64'
```

Lists are paged (`pagination` in the answer; `page` and `limit` parameters).

Lists entities, data sources, feature views, feature services, saved datasets,
permissions, lineage and projects. Use it to check, before a pipeline runs, that the
features it reads still exist with the expected types.

## Quirks of Feast 0.66.0

Found by calling every endpoint (`integration_tests/feast/test_feast_endpoints.py`):

| Call | Answer |
| --- | --- |
| `feast serve_registry --rest-api` with FastAPI 0.145 or later | Fails at start: Feast passes `default_status_code`, which those versions refuse. Pin `fastapi<0.145` in Feast's environment |
| `POST /search`, `/materialize` or `/retrieve-online-documents` with an empty body | 500, not 422 |
| Registry `DELETE /permissions/{name}` or `GET /saved_datasets/data/{name}` for a missing name | 500, not 404 |
| Registry `/monitoring/...` routes | 503 until `data_quality_monitoring` is in `feature_store.yaml` |
| Raw `/push` | Rounds integers above 2^53 when a column has a NULL, keeps the last row sent even when older, reads integer timestamps as nanoseconds; `FeastClient` avoids each |
| Pushing to the PostgreSQL offline store | Not supported; write its table and materialize |
| Registry gRPC `Apply*` with an empty object | Stored without a name; every reader of the registry then fails (`name needs to be provided`) until `feast apply` rewrites it |
