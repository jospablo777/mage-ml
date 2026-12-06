from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource

ACTIONS = ('stop', 'restart')


def _repo(user) -> str:
    from mage_ai.settings.repo import get_repo_path

    return get_repo_path(user=user)


def _not_found(message: str) -> ApiError:
    return ApiError(dict(ApiError.RESOURCE_NOT_FOUND, message=message))


def _with_state(app: Dict, repo: str) -> Dict:
    from mage_ai.apps import data_apps

    if app.get('error'):
        return dict(app, state='stopped', sessions=0)
    return dict(app, path=f'{data_apps.public_base(app["name"])}/',
                **data_apps.manager.status(repo, app['name']))


class DataAppResource(GenericResource):
    """
    Data apps (mage_ai/apps/data_apps.py): GET /api/data_apps lists the apps the user's role
    may use with their state, GET /api/data_apps/<name> adds the app's log for editors, PUT
    /api/data_apps/<name> with action stop or restart (editors). An app the user may not use
    is not found.
    """

    payload_types = dict(action=str)
    payload_nonempty = ('action',)

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        from mage_ai.apps import data_apps, reports

        repo = _repo(user)
        found = [_with_state(app, repo) for app in data_apps.listed(repo)
                 if reports.may_read(user, dict(app, role=app.get('role') or 'editor'))]
        return cls.build_result_set(found, user, **kwargs)

    @classmethod
    def _load(cls, pk, user):
        from mage_ai.apps import data_apps, reports

        repo = _repo(user)
        try:
            app = data_apps.load(repo, str(pk))
        except data_apps.AppError as error:
            raise _not_found(str(error))
        if not reports.may_read(user, app):
            raise _not_found(f'No app {pk}.')
        return repo, app

    @classmethod
    def member(cls, pk, user, **kwargs):
        from mage_ai.api.utils import has_at_least_editor_role
        from mage_ai.apps import data_apps
        from mage_ai.data_preparation.repo_manager import get_project_uuid
        from mage_ai.orchestration.constants import Entity

        repo, app = cls._load(pk, user)
        model = _with_state(app, repo)
        # The output can hold what the app printed: data, paths, settings.
        if has_at_least_editor_role(user, Entity.PROJECT, get_project_uuid()):
            model['log'] = data_apps.log_tail(repo, app['name'])
        return cls(model, user, **kwargs)

    async def update(self, payload: Dict, **kwargs):
        from mage_ai.apps import data_apps

        action = payload.get('action')
        if action not in ACTIONS:
            raise ApiError(dict(ApiError.RESOURCE_INVALID,
                                message=f'action is stop or restart, not {action!r}.'))
        repo, app = self._load(self.model['name'], self.current_user)
        data_apps.manager.stop(repo, app['name'])
        if action == 'restart':
            try:
                await data_apps.manager.ensure(repo, app)
            except data_apps.AppError as error:
                raise ApiError(dict(code=502, type='app_did_not_start', message=str(error)))
        self.model = _with_state(app, repo)
        self.model['log'] = data_apps.log_tail(repo, app['name'])
        return self
