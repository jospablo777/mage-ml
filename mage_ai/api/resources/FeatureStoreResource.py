import os
from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


def _problem(error) -> ApiError:
    return ApiError(dict(code=400, message=str(error), type='record_invalid'))


def _state(repo_path: str) -> Dict:
    """The registry, each service's saved signatures and how it compares with the newest."""
    from mage_ai.feature_stores import parity, signatures

    settings = parity._settings(repo_path)
    model = dict(id='default', configured=bool(settings.get('repo')),
                 repo=settings.get('repo'), worker=settings.get('worker'),
                 registry=None, services=[], error=None)
    if not model['configured']:
        model['error'] = ('Name the Feast repository in metadata.yaml: feature_store: '
                          '{repo: feature_repo, worker: feast}.')
        return model
    try:
        snapshot = parity.registry(repo_path)
    except parity.FeatureStoreError as error:
        model['error'] = str(error)
        return model
    model['registry'] = snapshot
    for service in snapshot['feature_services']:
        name = service['name']
        try:
            current = parity.signature(snapshot, name)
        except parity.FeatureStoreError as error:
            model['services'].append(dict(name=name, error=str(error)))
            continue
        newest = signatures.latest(repo_path, name)
        model['services'].append(dict(
            name=name,
            signature=current,
            saved=[{k: v for k, v in s.items() if k != 'signature'}
                   for s in signatures.saved(repo_path, name)],
            compared=(parity.compare(newest['signature'], current) if newest else None),
        ))
    return model


class FeatureStoreResource(GenericResource):
    """
    GET /api/feature_stores/default: the project's Feast registry, each feature service's
    signature, its saved signatures and what changed since the newest. PUT with action:
    save_signature (service), skew (service, entity_rows), training_set (service, entities,
    out). FEATURE_STORES_PAGE.md.
    """

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'FeatureStoreResource':
        if pk != 'default':
            raise ApiError(dict(code=404, message='The project has one feature store: default.'))
        return cls(_state(get_repo_path(user=user)), user, **kwargs)

    async def update(self, payload: Dict, **kwargs) -> 'FeatureStoreResource':
        from mage_ai.feature_stores import parity, signatures

        repo_path = get_repo_path(user=self.current_user)
        action, service = payload.get('action'), payload.get('service')
        if not isinstance(service, str) or not service:
            raise _problem('Name the feature service.')
        try:
            if action == 'save_signature':
                found = parity.signature(parity.registry(repo_path), service)
                result = {k: v for k, v in signatures.save(repo_path, found).items()
                          if k != 'signature'}
            elif action == 'skew':
                rows = payload.get('entity_rows')
                if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
                    raise _problem('entity_rows is a list of objects with the entity keys.')
                result = parity.skew(repo_path, service, rows)
            elif action == 'training_set':
                entities, out = payload.get('entities'), payload.get('out')
                if not entities or not out:
                    raise _problem('Give entities (a Parquet file in the project) and out.')
                paths = [os.path.abspath(os.path.join(repo_path, p)) for p in (entities, out)]
                root = os.path.abspath(repo_path) + os.sep
                if not all(p.startswith(root) for p in paths):
                    raise _problem('entities and out are paths in the project.')
                result = parity.training_set(repo_path, service, *paths)
                result['out'] = os.path.relpath(result['out'], repo_path)
            else:
                raise _problem('action is save_signature, skew or training_set.')
        except (parity.FeatureStoreError, ValueError) as error:
            raise _problem(error)
        self.model = dict(_state(repo_path), result=dict(action=action, service=service,
                                                         **result))
        return self
