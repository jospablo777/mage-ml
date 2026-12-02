"""
Reads a Feast repository with Feast's own SDK, in a Python worker that has Feast (MageML's
environment cannot: Feast needs pandas below 3). It imports nothing of MageML. MageML runs
it with the worker's Python and a JSON request on stdin; the answer is answer.json in the
request's folder `out` (Feast may print to stdout):

    {"command": "registry", "repo": "<folder with feature_store.yaml>", "out": "<folder>"}
        The registry as data, whatever feature_store.yaml names (a file, SQL, a remote
        registry): its project, entities, feature views, on demand feature views and
        feature services, without times Feast sets itself.
    {"command": "values", "repo": ..., "features": ["view:feature", ...],
     "entity_rows": [{"driver_id": 1001}, ...], "out": ...}
        The features of the entities online (get_online_features) and offline at this
        moment (get_historical_features), written to online.parquet and offline.parquet in
        out, with the offline columns' types.

An error answers {"error": "..."} and exits with 1.
"""
import hashlib
import json
import sys


def _seconds(delta):
    return None if delta is None else delta.total_seconds()


def _field(field):
    return dict(name=field.name, dtype=str(field.dtype))


def _source(source):
    if source is None:
        return None
    found = dict(
        name=getattr(source, 'name', None),
        type=type(source).__name__,
        timestamp_field=getattr(source, 'timestamp_field', None) or None,
        created_timestamp_column=getattr(source, 'created_timestamp_column', None) or None,
        field_mapping=dict(getattr(source, 'field_mapping', None) or {}),
    )
    batch = getattr(source, 'batch_source', None)
    if batch is not None and batch is not source:
        found['batch_source'] = _source(batch)
    return found


def _view(view):
    return dict(
        name=view.name,
        entities=sorted(view.entities),
        entity_columns=[_field(f) for f in getattr(view, 'entity_columns', None) or []],
        features=[_field(f) for f in view.features],
        ttl_seconds=_seconds(view.ttl),
        online=bool(getattr(view, 'online', True)),
        source=_source(getattr(view, 'stream_source', None) or view.batch_source),
    )


def _on_demand_view(view):
    transformation = getattr(view, 'feature_transformation', None)
    code = getattr(transformation, 'udf_string', None) or ''
    return dict(
        name=view.name,
        features=[_field(f) for f in view.features],
        sources=sorted(getattr(view, 'source_feature_view_projections', {}) or {})
        + sorted(getattr(view, 'source_request_sources', {}) or {}),
        mode=getattr(view, 'mode', None),
        # The transformation's code: a change to it changes what serving computes.
        transformation_sha256=hashlib.sha256(code.encode()).hexdigest() if code else None,
    )


def _service(service):
    return dict(
        name=service.name,
        projections=[dict(
            view=p.name_to_use(),
            features=[f.name for f in p.features],
        ) for p in service.feature_view_projections],
    )


def registry(store):
    entities = [dict(name=e.name, join_keys=list(getattr(e, 'join_keys', None) or [e.join_key]),
                     value_type=str(e.value_type)) for e in store.list_entities()]
    views = [_view(v) for v in store.list_feature_views()]
    try:
        views += [_view(v) for v in store.list_stream_feature_views()]
    except Exception:
        pass
    found = dict(
        project=store.project,
        entities=sorted(entities, key=lambda e: e['name']),
        feature_views=sorted(views, key=lambda v: v['name']),
        on_demand_feature_views=sorted(
            (_on_demand_view(v) for v in store.list_on_demand_feature_views()),
            key=lambda v: v['name'],
        ),
        feature_services=sorted((_service(s) for s in store.list_feature_services()),
                                key=lambda s: s['name']),
    )
    import feast

    found['feast_version'] = feast.__version__
    return found


def values(store, request):
    from datetime import datetime, timezone
    from pathlib import Path

    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    features = request['features']
    rows = request['entity_rows']
    out = Path(request['out'])
    online = store.get_online_features(
        features=features, entity_rows=rows, full_feature_names=True,
    ).to_dict()
    entity_df = pd.DataFrame(rows)
    entity_df['event_timestamp'] = pd.Timestamp(datetime.now(timezone.utc))
    offline = store.get_historical_features(
        entity_df=entity_df, features=features, full_feature_names=True,
    ).to_df().drop(columns=['event_timestamp'])
    offline_table = pa.Table.from_pandas(offline, preserve_index=False)
    online_table = pa.table({name: online[name] for name in offline_table.column_names})
    try:
        online_table = online_table.cast(offline_table.schema)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        pass
    pq.write_table(offline_table, out / 'offline.parquet')
    pq.write_table(online_table, out / 'online.parquet')
    return dict(rows=len(rows), columns=offline_table.column_names)


def main() -> int:
    from pathlib import Path

    request = json.load(sys.stdin)
    answer_path = Path(request['out']) / 'answer.json'
    code = 0
    try:
        from feast import FeatureStore

        store = FeatureStore(repo_path=request['repo'])
        if request['command'] == 'registry':
            answer = registry(store)
        elif request['command'] == 'values':
            answer = values(store, request)
        else:
            raise ValueError(f"unknown command {request['command']}")
    except Exception as error:
        answer, code = dict(error=f'{type(error).__name__}: {error}'), 1
    answer_path.write_text(json.dumps(answer, default=str))
    return code


if __name__ == '__main__':
    sys.exit(main())
