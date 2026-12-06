import asyncio
from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


def _first(query, key):
    value = (query or {}).get(key)
    return value[0] if isinstance(value, list) and value else value


def _with_tags(repo_path: str, entry: Dict, found: Dict, user) -> Dict:
    """A dataset's detail with its column tags (column_tags.py): column_tags as in
    datasets.yaml, each output column with its tags, whether this user sees it masked, and
    a suggested tag with why for untagged columns that look personal."""
    from mage_ai.data_preparation import column_tags, datasets

    tags = entry.get('columns') or {}
    masked = column_tags.masked_columns(repo_path, entry['pipeline'], entry['block'], user)
    columns = [dict(c) for c in (found.get('columns') or [])]
    sample = datasets.sample_rows(repo_path, entry)
    suggested = {}
    if sample is not None:
        names, rows = sample
        suggested = column_tags.suggest(names, rows)
    for column in columns:
        name = column.get('name')
        column['tags'] = tags.get(name) or []
        column['masked'] = name in masked
        if not column['tags'] and name in suggested:
            column['suggested'] = dict(tag='pii', reason=suggested[name])
    return dict(found, columns=columns, column_tags=tags,
                tag_definitions=column_tags.definitions(repo_path),
                shares=_shares_of(repo_path, entry['id']))


def _shares_of(repo_path: str, dataset_id: str):
    """The Delta Sharing shares (shares.yaml) that carry a dataset, and as which table."""
    from mage_ai.data_preparation import sharing

    try:
        found = sharing.load(repo_path)
    except sharing.SharingError as error:
        return [dict(error=str(error))]
    return [dict(share=s['name'], schema=t['schema'], table=t['name'],
                 recipients=s['recipients'], include_tagged=t['include_tagged'])
            for s in found for t in s['tables'] if t['dataset'] == dataset_id]


class DatasetResource(GenericResource):
    """
    Datasets (data_preparation/datasets.py, ADR-0046): GET /api/datasets?query= lists the
    matching ones with their status (drafts=1: global data products' outputs to register;
    pipeline_uuid= and block_uuid=: those a block publishes, for its output in the editor);
    GET /api/datasets/<id> returns one with its columns and where each comes from, runs,
    dependencies and, for a partitioned pipeline, its partitions' coverage; POST
    registers one in datasets.yaml; DELETE removes it.
    """

    @classmethod
    async def collection(cls, query, meta, user, **kwargs):
        from mage_ai.data_preparation import datasets

        repo_path = get_repo_path(user=user)
        try:
            if _first(query, 'drafts') in ('1', 'true'):
                rows = await asyncio.to_thread(datasets.suggestions, repo_path)
            elif _first(query, 'pipeline_uuid'):
                found = datasets.published_by(datasets.load(repo_path),
                                              _first(query, 'pipeline_uuid'),
                                              _first(query, 'block_uuid'))
                rows = await asyncio.to_thread(
                    lambda: [datasets.summary(repo_path, e) for e in found],
                )
            else:
                found = datasets.search(datasets.load(repo_path), _first(query, 'query'))
                rows = await asyncio.to_thread(
                    lambda: [datasets.summary(repo_path, e) for e in found],
                )
        except datasets.DatasetError as error:
            raise ApiError(dict(code=400, message=str(error)))
        return cls.build_result_set(rows, user, **kwargs)

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'DatasetResource':
        from mage_ai.data_preparation import datasets

        repo_path = get_repo_path(user=user)

        def detail():
            entries = datasets.load(repo_path)
            entry = next((e for e in entries if e.get('id') == pk), None)
            if entry is None:
                return None
            found = dict(entry, **datasets.status(repo_path, entry),
                         dependencies=datasets.dependencies(repo_path, entries, entry),
                         coverage=datasets.coverage(repo_path, entry),
                         column_lineage=datasets.column_lineage(repo_path, entry))
            return _with_tags(repo_path, entry, found, user)

        from mage_ai.data_preparation import column_tags

        try:
            found = await asyncio.to_thread(detail)
        except (datasets.DatasetError, column_tags.TagError) as error:
            raise ApiError(dict(code=400, message=str(error)))
        if found is None:
            raise ApiError(dict(code=404, message='Unknown dataset.'))
        return cls(found, user, **kwargs)

    @classmethod
    async def create(cls, payload: Dict, user, **kwargs) -> 'DatasetResource':
        from mage_ai.data_preparation import datasets

        try:
            entry = await asyncio.to_thread(datasets.register, get_repo_path(user=user),
                                            dict(payload))
        except datasets.DatasetError as error:
            raise ApiError(dict(code=400, message=str(error)))
        return cls(entry, user, **kwargs)

    async def delete(self, **kwargs):
        from mage_ai.data_preparation import datasets

        try:
            datasets.unregister(get_repo_path(user=self.current_user), self.model['id'])
        except datasets.DatasetError as error:
            raise ApiError(dict(code=404, message=str(error)))
