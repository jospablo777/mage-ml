from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource


def _repo(user) -> str:
    from mage_ai.settings.repo import get_repo_path

    return get_repo_path(user=user)


def _not_found(message: str) -> ApiError:
    return ApiError(dict(ApiError.RESOURCE_NOT_FOUND, message=message))


def _for_reader(record, user):
    """A render as this user reads it: its error (the end of the notebook's traceback, which
    can hold code, data or what the author printed) for editors only; others read that it
    failed."""
    from mage_ai.api.utils import has_at_least_editor_role
    from mage_ai.data_preparation.repo_manager import get_project_uuid
    from mage_ai.orchestration.constants import Entity

    if not record or not record.get('error') or \
            has_at_least_editor_role(user, Entity.PROJECT, get_project_uuid()):
        return record
    return dict(record, error='The render failed; an editor can read why.')


class DataReportResource(GenericResource):
    """
    Scheduled reports (mage_ai/apps/reports.py): GET /api/data_reports lists the reports the
    user's role may read with their latest render, GET /api/data_reports/<name> has the
    render history, POST /api/data_reports with name renders one now (in the background).
    A report the user may not read is not found, so its name is not disclosed.
    """

    create_requires = (('name',),)
    payload_types = dict(name=str)
    payload_nonempty = ('name',)

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        from mage_ai.apps import reports

        found = []
        for report in reports.listed(_repo(user)):
            # A broken report has no role yet: editors see it, to fix it.
            role = report.get('role') or 'editor'
            if reports.may_read(user, dict(report, role=role)):
                found.append(dict(report, latest=_for_reader(report.get('latest'), user),
                                  rendering=reports.is_rendering(_repo(user), report['name'])))
        return cls.build_result_set(found, user, **kwargs)

    @classmethod
    def member(cls, pk, user, **kwargs):
        from mage_ai.apps import reports

        repo = _repo(user)
        try:
            report = reports.load(repo, str(pk))
        except reports.ReportError as error:
            raise _not_found(str(error))
        if not reports.may_read(user, report):
            raise _not_found(f'No report {pk}.')
        found = [_for_reader(r, user) for r in reports.renders(repo, report['name'])]
        return cls(dict(
            report, latest=found[0] if found else None, renders=found,
            rendering=reports.is_rendering(repo, report['name']),
        ), user, **kwargs)

    @classmethod
    def create(cls, payload: Dict, user, **kwargs) -> 'DataReportResource':
        from mage_ai.apps import reports

        repo = _repo(user)
        name = payload.get('name')
        try:
            report = reports.load(repo, str(name or ''))
        except reports.ReportError as error:
            raise _not_found(str(error))
        if not reports.may_read(user, report):
            raise _not_found(f'No report {name}.')
        if not reports.may_render(user, report):
            raise ApiError(ApiError.UNAUTHORIZED_ACCESS)
        if not reports.render_in_background(repo, report['name'], 'on request'):
            raise ApiError(dict(code=409, type='conflict',
                                message=f'Report {name} is rendering already.'))
        found = reports.renders(repo, report['name'])
        return cls(dict(report, latest=found[0] if found else None, rendering=True),
                   user, **kwargs)
