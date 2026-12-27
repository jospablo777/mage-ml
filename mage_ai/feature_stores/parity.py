"""
Training and serving parity with a Feast feature store.

The registry is read with Feast's own SDK (feast_reader.py) in the project's Feast worker,
whatever its feature_store.yaml names: a registry file, a SQL registry, a remote one. Three
checks build on it:

- registry: the project's entities, feature views, on demand feature views and feature
  services, and a digest of them.
- signature: what a model trained on a feature service depends on: its features in order
  with their types, the entity keys, and per view the TTL, the source and, for on demand
  views, the transformation's code. A model keeps the signature it was trained with
  (signature --save); compare says, component by component, what changed since.
- skew: for given entities, the values serving returns (the online store) against the
  latest values in the offline store, compared in Rust by the entity keys
  (column_atlas_native.diff_outputs): a materialization behind, a push to one store only,
  or a transformation that differs shows as changed rows.

The project's metadata.yaml names the Feast repository and worker:

    feature_store:
      repo: feature_repo   # the folder with feature_store.yaml, in the project
      worker: feast        # a Python worker with Feast (mage workers new feast --template feast)
"""
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

READER = Path(__file__).with_name('feast_reader.py')
TIMEOUT_SECONDS = 600


class FeatureStoreError(Exception):
    pass


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _settings(repo_path: str) -> Dict[str, Any]:
    from mage_ai.data_preparation.repo_manager import get_repo_config

    return getattr(get_repo_config(repo_path), 'feature_store', None) or {}


def resolve(repo_path: str, repo: Optional[str] = None,
            worker: Optional[str] = None) -> Tuple[str, Any]:
    """The Feast repository's folder and the worker that reads it."""
    from mage_ai.data_preparation import environments

    settings = _settings(repo_path)
    folder = repo or settings.get('repo')
    if not folder:
        raise FeatureStoreError(
            'Name the Feast repository: feature_store.repo in metadata.yaml, or --repo, the '
            'folder with feature_store.yaml.'
        )
    folder = os.path.join(repo_path, folder) if not os.path.isabs(folder) else folder
    if not os.path.isfile(os.path.join(folder, 'feature_store.yaml')):
        raise FeatureStoreError(f'{folder} has no feature_store.yaml.')
    workers = environments.named_workers(repo_path)
    alias = worker or settings.get('worker')
    if alias is None:
        with_feast = [w for w in workers.values() if _has_feast(w)]
        if len(with_feast) != 1:
            raise FeatureStoreError(
                'Name the Python worker that has Feast: feature_store.worker in metadata.yaml, '
                'or --worker. ' + (
                    'No worker has Feast; add one with mage workers new feast --template feast.'
                    if not with_feast else
                    f"These have it: {', '.join(w.alias for w in with_feast)}."
                )
            )
        return folder, with_feast[0]
    if alias not in workers:
        raise FeatureStoreError(f'No Python worker named {alias} (mage workers list).')
    return folder, workers[alias]


def _has_feast(worker) -> bool:
    try:
        return 'feast' in Path(worker.definition).read_text(encoding='utf-8').lower()
    except OSError:
        return False


def _call(repo_path: str, request: Dict[str, Any], repo: Optional[str],
          worker: Optional[str], out: str) -> Dict[str, Any]:
    from mage_ai.data_preparation import environments

    folder, named = resolve(repo_path, repo, worker)
    python = str(environments.ensure(named, log=lambda _line: None))
    payload = json.dumps(dict(request, repo=folder, out=out))
    try:
        finished = subprocess.run(
            # -I: the reader's folder holds MageML's feast.py, which would shadow Feast.
            [python, '-I', str(READER)], input=payload, capture_output=True, text=True,
            timeout=TIMEOUT_SECONDS, cwd=folder,
        )
    except subprocess.TimeoutExpired:
        raise FeatureStoreError(
            f'Reading the Feast repository took longer than {TIMEOUT_SECONDS} seconds.'
        ) from None
    answer_path = Path(out) / 'answer.json'
    if not answer_path.is_file():
        tail = '\n'.join((finished.stderr or '').strip().splitlines()[-5:])
        raise FeatureStoreError(f'The Feast worker {named.alias} did not answer: {tail}')
    answer = json.loads(answer_path.read_text(encoding='utf-8'))
    if 'error' in answer:
        raise FeatureStoreError(f"Feast: {answer['error']}")
    return answer


def registry(repo_path: str, repo: Optional[str] = None,
             worker: Optional[str] = None) -> Dict[str, Any]:
    """The registry as data, with `digest` over everything but Feast's version."""
    with tempfile.TemporaryDirectory(prefix='mageml-feast-') as out:
        found = _call(repo_path, dict(command='registry'), repo, worker, out)
    found['digest'] = _digest({k: v for k, v in found.items() if k != 'feast_version'})
    return found


def signature(snapshot: Dict[str, Any], service: str) -> Dict[str, Any]:
    """What a model trained on the feature service depends on, from a registry snapshot."""
    services = {s['name']: s for s in snapshot['feature_services']}
    if service not in services:
        raise FeatureStoreError(
            f"No feature service {service} in {snapshot['project']}; it has "
            f"{', '.join(sorted(services)) or 'none'}."
        )
    views = {v['name']: v for v in snapshot['feature_views']}
    on_demand = {v['name']: v for v in snapshot['on_demand_feature_views']}
    features, entities, depends = [], {}, {}
    for projection in services[service]['projections']:
        name = projection['view']
        view = views.get(name) or on_demand.get(name)
        if view is None:
            raise FeatureStoreError(f'Feature service {service} reads {name}, which the '
                                    'registry does not have.')
        types = {f['name']: f['dtype'] for f in view['features']}
        for feature in projection['features']:
            features.append(dict(ref=f'{name}:{feature}', dtype=types.get(feature)))
        if name in views:
            for column in view['entity_columns']:
                entities[column['name']] = column['dtype']
            depends[name] = dict(ttl_seconds=view['ttl_seconds'], online=view['online'],
                                 source=_digest(view['source']))
        else:
            depends[name] = dict(transformation=view['transformation_sha256'],
                                 sources=view['sources'])
    found = dict(project=snapshot['project'], feature_service=service, features=features,
                 entities=dict(sorted(entities.items())), views=depends)
    found['digest'] = _digest(found)
    found['registry_digest'] = snapshot['digest']
    return found


def compare(trained: Dict[str, Any], current: Dict[str, Any]) -> Dict[str, Any]:
    """What changed from the signature a model was trained with to the current one."""
    differences: List[str] = []
    before = [f['ref'] for f in trained['features']]
    now = [f['ref'] for f in current['features']]
    for ref in before:
        if ref not in now:
            differences.append(f'feature {ref} was removed')
    for ref in now:
        if ref not in before:
            differences.append(f'feature {ref} was added')
    kept_before = [r for r in before if r in now]
    kept_now = [r for r in now if r in before]
    if kept_before != kept_now:
        differences.append('the features are in another order: ' + ', '.join(kept_now))
    types_before = {f['ref']: f['dtype'] for f in trained['features']}
    for feature in current['features']:
        old = types_before.get(feature['ref'])
        if feature['ref'] in types_before and old != feature['dtype']:
            differences.append(f"feature {feature['ref']} is {feature['dtype']}, was {old}")
    if trained['entities'] != current['entities']:
        differences.append(f"the entity keys are {current['entities']}, were "
                           f"{trained['entities']}")
    for name, now_view in current['views'].items():
        old_view = trained['views'].get(name)
        if old_view is None:
            continue
        for key, value in now_view.items():
            if old_view.get(key) != value:
                what = {'ttl_seconds': 'TTL', 'source': 'source', 'online': 'online serving',
                        'transformation': 'transformation code',
                        'sources': 'sources'}.get(key, key)
                differences.append(f'view {name}: its {what} changed' + (
                    f' ({old_view.get(key)} to {value})'
                    if key in ('ttl_seconds', 'online') else ''))
    notes = []
    if not differences and trained.get('registry_digest') != current.get('registry_digest'):
        notes.append('The registry changed, but nothing this feature service reads.')
    return dict(same=not differences, differences=differences, notes=notes)


def _entity_keys(snapshot: Dict[str, Any], current: Dict[str, Any]) -> List[str]:
    """The keys Feast needs for the service: also those of the views an on demand view reads,
    which the service may not list."""
    views = {v['name']: v for v in snapshot['feature_views']}
    keys = dict.fromkeys(current['entities'])
    for view in current['views'].values():
        for source in view.get('sources') or []:
            for column in views.get(source, {}).get('entity_columns') or []:
                keys.setdefault(column['name'])
    return sorted(keys)


def skew(repo_path: str, service: str, entity_rows: List[Dict[str, Any]],
         repo: Optional[str] = None, worker: Optional[str] = None) -> Dict[str, Any]:
    """
    The feature service's values for the entities, online against offline now, compared
    in Rust by the entity keys.
    """
    import column_atlas_native

    if not entity_rows:
        raise FeatureStoreError('Give the entities to compare, such as --entity driver_id=1001.')
    snapshot = registry(repo_path, repo, worker)
    current = signature(snapshot, service)
    keys = _entity_keys(snapshot, current)
    missing = [k for k in keys if any(k not in row for row in entity_rows)]
    if missing:
        raise FeatureStoreError(f"Each entity needs {', '.join(keys)}; "
                                f"missing {', '.join(missing)}.")
    with tempfile.TemporaryDirectory(prefix='mageml-feast-') as out:
        _call(repo_path, dict(command='values', features=[f['ref'] for f in current['features']],
                              entity_rows=entity_rows), repo, worker, out)
        diff = json.loads(column_atlas_native.diff_outputs(
            os.path.join(out, 'offline.parquet'), os.path.join(out, 'online.parquet'),
            json.dumps(dict(keys=keys)),
        ))
    same = (diff.get('complete') and not any(diff['schema'].values())
            and not diff.get('added') and not diff.get('removed') and not diff.get('changed'))
    return dict(feature_service=service, entities=len(entity_rows), keys=keys,
                same=bool(same), diff=diff)


def training_set(repo_path: str, service: str, entities: str, out: str,
                 repo: Optional[str] = None, worker: Optional[str] = None) -> Dict[str, Any]:
    """
    A training set of the feature service for the entity rows in `entities` (Parquet: the
    entity keys and event_timestamp), written to `out` (Parquet), joined point in time on
    both times a feature row has: its event time and when it was written (the source's
    created timestamp column). A row counts at time t when it happened by t, was written by
    t, and is within the view's TTL; the latest such row wins. Feast's own join looks at the
    event time only, so a correction written after t still reaches the row at t; the answer
    counts, per feature, the values Feast's join would give otherwise (`leaked`). Every
    entity row is in the result; `rows_left_out_by_feast` counts those Feast's join leaves
    out (the file offline store drops a row whose latest value is older than the TTL).
    On demand features are not in it (`on_demand_left_out` names them).
    """
    import column_atlas_native
    import polars as pl

    snapshot = registry(repo_path, repo, worker)
    current = signature(snapshot, service)
    stored = {v['name'] for v in snapshot['feature_views']}
    refs = [f['ref'] for f in current['features'] if f['ref'].split(':')[0] in stored]
    on_demand = [f['ref'] for f in current['features'] if f['ref'] not in refs]
    if not refs:
        raise FeatureStoreError(f'Feature service {service} has only on demand features, which '
                                'a training set leaves out: add the views they read to it.')
    keys = list(current['entities'])
    with tempfile.TemporaryDirectory(prefix='mageml-feast-') as folder:
        answer = _call(repo_path, dict(command='history', features=refs,
                                       entities=os.path.abspath(entities)),
                       repo, worker, folder)
        when = pl.Datetime('us', 'UTC')
        rows = pl.read_parquet(entities).with_columns(
            pl.col('event_timestamp').cast(when)).with_row_index('__row')
        result = rows
        unavailable = []
        for name, view in answer['views'].items():
            found = pl.read_parquet(os.path.join(folder, f'{name}.parquet'))
            found = found.with_columns(pl.col(view['timestamp']).cast(when).alias('__event'))
            ready = pl.col('__event') <= pl.col('event_timestamp')
            order = ['__event']
            if view['created']:
                found = found.with_columns(pl.col(view['created']).cast(when).alias('__created'))
                ready = ready & (pl.col('__created') <= pl.col('event_timestamp'))
                order.append('__created')
            else:
                unavailable.append(name)
            if view['ttl_seconds']:
                ready = ready & (pl.col('__event') >= pl.col('event_timestamp')
                                 - pl.duration(seconds=view['ttl_seconds']))
            chosen = (
                rows.select('__row', 'event_timestamp', *view['join_keys'])
                .join(found, on=view['join_keys'], how='inner')
                .filter(ready)
                .sort(['__row', *order], descending=[False] + [True] * len(order))
                .group_by('__row', maintain_order=True).first()
                .select('__row', *[pl.col(f).alias(f'{name}__{f}') for f in view['features']])
            )
            result = result.join(chosen, on='__row', how='left')
        result = result.sort('__row').drop('__row')
        result.write_parquet(out)
        # Feast's join of the same rows, compared by the entity keys and the time.
        feast = pl.read_parquet(os.path.join(folder, 'feast.parquet')).with_columns(
            pl.col('event_timestamp').cast(when))
        compared = os.path.join(folder, 'feast_compared.parquet')
        feast.select(result.columns).write_parquet(compared)
        diff = json.loads(column_atlas_native.diff_outputs(
            compared, out, json.dumps(dict(keys=[*keys, 'event_timestamp'])),
        ))
    return dict(feature_service=service, rows=result.height, out=out,
                leaked=diff.get('columns') or {}, rows_leaked=diff.get('changed') or 0,
                rows_left_out_by_feast=diff.get('added') or 0,
                no_written_time=unavailable, on_demand_left_out=on_demand, diff=diff)
