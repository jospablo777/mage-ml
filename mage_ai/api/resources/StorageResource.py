import asyncio
from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


def _number(value, default: float) -> float:
    if isinstance(value, list):
        value = value[0] if value else None
    if value in (None, ''):
        return default
    try:
        days = float(value)
    except (TypeError, ValueError):
        raise ApiError(dict(code=400, message=f'older_than is a number of days, not {value!r}.',
                            type='record_invalid'))
    if days < 0:
        raise ApiError(dict(code=400, message='older_than is 0 days or more.',
                            type='record_invalid'))
    return days


def _flag(value) -> bool:
    if isinstance(value, list):
        value = value[0] if value else None
    return str(value).lower() in ('1', 'true', 'yes', 'on')


async def _scan(repo_path: str, older_than: float, everything: bool):
    from mage_ai.system.storage import usage

    # Seconds of disk walking: off the server's event loop.
    return await asyncio.to_thread(usage.scan, repo_path, older_than, everything)


class StorageResource(GenericResource):
    """
    GET /api/storages/default?older_than=14&all=false: what MageML keeps on this machine and
    in the project (Rust block builds, block environments, engine folders, block outputs),
    and what of it can go. PUT with action: clean (older_than, all, areas, dry_run) removes
    it. mage storage on the command line.
    """

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'StorageResource':
        if pk != 'default':
            raise ApiError(dict(code=404, message='Disk use is read as default.'))
        query = kwargs.get('query') or {}
        older_than = _number(query.get('older_than'), 14)
        everything = _flag(query.get('all'))
        repo_path = get_repo_path(user=user)
        areas = await _scan(repo_path, older_than, everything)
        return cls(dict(id='default', older_than=older_than, all=everything,
                        areas=[a.to_dict() for a in areas]), user, **kwargs)

    async def update(self, payload: Dict, **kwargs) -> 'StorageResource':
        from mage_ai.system.storage import usage

        if payload.get('action') != 'clean':
            raise ApiError(dict(code=400, message='action is clean.', type='record_invalid'))
        older_than = _number(payload.get('older_than'), 14)
        everything = bool(payload.get('all'))
        dry_run = bool(payload.get('dry_run'))
        wanted = payload.get('areas') or None
        repo_path = get_repo_path(user=self.current_user)
        areas = await _scan(repo_path, older_than, everything)
        if wanted is not None:
            known = {a.key for a in areas}
            if not isinstance(wanted, list) or not set(wanted) <= known:
                raise ApiError(dict(code=400, type='record_invalid',
                                    message=f'areas are some of {", ".join(sorted(known))}.'))
        report = await asyncio.to_thread(
            usage.clean, areas, wanted, dry_run, repo_path, older_than)
        after = await _scan(repo_path, older_than, everything)
        self.model = dict(id='default', older_than=older_than, all=everything,
                          areas=[a.to_dict() for a in after], result=report)
        return self
