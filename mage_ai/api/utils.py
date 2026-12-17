from datetime import datetime, timezone
from typing import List, Tuple

from mage_ai.api.errors import ApiError
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db.models.oauth import (
    Oauth2AccessToken,
    Permission,
    Role,
    User,
)
from mage_ai.settings import (
    DISABLE_NOTEBOOK_EDIT_ACCESS,
    REQUIRE_USER_AUTHENTICATION,
    is_disable_pipeline_edit_access,
)
from mage_ai.shared.environments import is_test


def authenticate_client_and_token(client_id: str, token: str) -> Tuple[Oauth2AccessToken, bool]:
    oauth_token = Oauth2AccessToken.query.filter(
        Oauth2AccessToken.oauth2_application_id == client_id,
        Oauth2AccessToken.token == token,
    ).first()

    valid = False
    if oauth_token:
        valid = oauth_token.is_valid()

    return oauth_token, valid


def is_owner(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
) -> bool:
    return (user and user.owner) or \
        (not REQUIRE_USER_AUTHENTICATION and not is_test()) or \
        (user and user.get_access(entity, entity_id) & Permission.Access.OWNER != 0)


def has_at_least_admin_role(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
) -> bool:
    return not user or \
        (not REQUIRE_USER_AUTHENTICATION and not is_test()) or \
        is_owner(user, entity, entity_id) or \
        (user.roles and user.roles & 1 != 0) or \
        (user and user.get_access(entity, entity_id) & Permission.Access.ADMIN != 0)


def has_at_least_editor_role(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
) -> bool:
    return not user or \
        (not REQUIRE_USER_AUTHENTICATION and not is_test()) or \
        is_owner(user, entity, entity_id) or \
        has_at_least_admin_role(user, entity, entity_id) or \
        (user.roles and user.roles & 2 != 0) or \
        (user and user.get_access(entity, entity_id) & Permission.Access.EDITOR != 0)


def has_at_least_editor_role_and_notebook_edit_access(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
    disable_notebook_edit_access_override: int = None,
) -> bool:
    value = DISABLE_NOTEBOOK_EDIT_ACCESS
    if disable_notebook_edit_access_override is not None:
        value = disable_notebook_edit_access_override
    return value != 1 and has_at_least_editor_role(user, entity, entity_id)


def has_at_least_editor_role_and_pipeline_edit_access(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
    disable_notebook_edit_access_override: int = None,
) -> bool:
    return not is_disable_pipeline_edit_access(
        disable_notebook_edit_access_override=disable_notebook_edit_access_override,
    ) and \
        has_at_least_editor_role(user, entity, entity_id)


def has_at_least_viewer_role(
    user: User,
    entity: Entity = None,
    entity_id: str = None,
) -> bool:
    return not user or \
        (not REQUIRE_USER_AUTHENTICATION and not is_test()) or \
        is_owner(user, entity, entity_id) or \
        has_at_least_admin_role(user, entity, entity_id) or \
        has_at_least_editor_role(user, entity, entity_id) or \
        (user.roles and user.roles & 4 != 0) or \
        (user and user.get_access(entity, entity_id) & Permission.Access.VIEWER != 0)


def get_access_for_roles(
    roles: List[Role],
    entity: Entity,
    entity_id: str = None,
):
    access = 0
    for role in roles:
        if role:
            access = access | role.get_access(entity, entity_id=entity_id)
    return access


def parse_cookie_header(cookies_raw):
    cookies = {}
    if cookies_raw:
        for cookie_string in cookies_raw.split(';'):
            cookie_string = cookie_string.strip()
            if "=" in cookie_string:
                cookie_name, cookie_value = cookie_string.split('=', 1)
            else:
                # Assume an empty name per
                # https://bugzilla.mozilla.org/show_bug.cgi?id=169091
                cookie_name, cookie_value = "", cookie_string
            cookies[cookie_name] = cookie_value

    return cookies


def _utc(timestamp) -> datetime:
    """
    A Unix time as a UTC time without a zone, as run times are stored and compared. It was
    read as local time, which moved the range by the server's offset from UTC.
    """
    return datetime.fromtimestamp(int(timestamp), tz=timezone.utc).replace(tzinfo=None)


def get_query_timestamps(query_arg) -> Tuple[datetime, datetime]:
    start_timestamp = query_arg.get('start_timestamp', [None])
    if start_timestamp:
        start_timestamp = start_timestamp[0]
    end_timestamp = query_arg.get('end_timestamp', [None])
    if end_timestamp:
        end_timestamp = end_timestamp[0]

    # Empty reads as not given: it reached the database as '' (500 on PostgreSQL).
    start_timestamp = start_timestamp if start_timestamp not in ('', b'') else None
    end_timestamp = end_timestamp if end_timestamp not in ('', b'') else None

    error = ApiError.RESOURCE_INVALID.copy()
    if start_timestamp:
        try:
            start_timestamp = _utc(start_timestamp)
        except (ValueError, OverflowError):
            error.update(message='Value is invalid for start_timestamp.')
            raise ApiError(error)
    if end_timestamp:
        try:
            end_timestamp = _utc(end_timestamp)
        except (ValueError, OverflowError):
            error.update(message='Value is invalid for end_timestamp.')
            raise ApiError(error)

    return start_timestamp, end_timestamp


def sort_expression(model, name: str, direction: str = 'asc'):
    """
    A column of a model's table in a direction, from a list's order_by: anything else is a
    400. The lists called getattr(model, name), then that attribute's method named by the
    direction, so `order_by[]=query delete` ran a bulk DELETE inside a GET and `metadata
    clear` cleared the server's SQLAlchemy metadata (Linux campaign).
    """
    from sqlalchemy import inspect as sa_inspect

    direction = (direction or 'asc').strip().lower()
    columns = sorted(attribute.key for attribute in sa_inspect(model).mapper.column_attrs)
    if name not in columns or direction not in ('asc', 'desc'):
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(message=(
            f'Sort by a column ({", ".join(columns)}) and asc or desc, not '
            f'{str(name)[:40]!r} {str(direction)[:10]!r}.'
        ))
        raise ApiError(error)
    return getattr(getattr(model, name), direction)()


def enum_filter_values(enum_class, values, parameter: str) -> list:
    """
    Query values of an enum column as the enum's values, by value or name in any case:
    another value reached SQLAlchemy's Enum, which raised LookupError and the list answered
    500 (Linux campaign). Anything else is a 400 that lists the values.
    """
    by_text = {}
    for member in enum_class:
        by_text[str(member.value).lower()] = member.value
        by_text[str(member.name).lower()] = member.value
    found = []
    for value in values:
        key = str(value).strip().lower()
        if key not in by_text:
            error = ApiError.RESOURCE_INVALID.copy()
            error.update(message=(
                f'{parameter} is one of {", ".join(str(m.value) for m in enum_class)}, '
                f'not {str(value)[:40]!r}.'
            ))
            raise ApiError(error)
        found.append(by_text[key])
    return found


def project_folder(value, parameter: str = 'repo_path'):
    """
    A project folder a request names, as an absolute path inside the folder the server was
    started on (base_repo_path); a relative one is taken from there, not from the server's
    working folder. None when none is given. A folder outside is a 400: the files,
    pipelines and global data products lists read any folder a request named, and a global
    data product saved its file there (Linux campaign).
    """
    import os

    from mage_ai.settings.utils import base_repo_path

    if value is None or value == '':
        return None
    if not isinstance(value, str) or '\x00' in value:
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(message=f'{parameter} is a folder of the project.')
        raise ApiError(error)
    base = os.path.normpath(base_repo_path())
    path = os.path.normpath(os.path.join(base, value))

    def inside(folder: str, root: str) -> bool:
        return folder == root or os.path.commonpath([folder, root]) == root

    if not (inside(path, base) or
            inside(os.path.realpath(path), os.path.realpath(base))):
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(message=f'{parameter} is a folder of the project, not {value[:200]!r}.')
        raise ApiError(error)
    return path


def id_list(value, parameter: str) -> list:
    """
    A list of record ids from a request: integers, or strings of digits as a page may send
    them. None is an empty list. Anything else is a 400: each item went through int(), and
    a letter, a dict or a null answered 500 (Linux campaign, L-130); True counted as id 1.
    """
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        value = [value] if isinstance(value, str) and value.strip().isdigit() else value
    if isinstance(value, (list, tuple)):
        found = []
        for item in value:
            if isinstance(item, int) and not isinstance(item, bool):
                found.append(item)
            elif isinstance(item, str) and item.strip().isdigit():
                found.append(int(item))
            else:
                break
        else:
            return found
    error = ApiError.RESOURCE_INVALID.copy()
    error.update(message=f'{parameter} is a list of record ids.')
    raise ApiError(error)


def record_id(value, parameter: str):
    """One record id from a request, as id_list reads each (None stays None)."""
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(message=f'{parameter} is a record id.')
        raise ApiError(error)
    return id_list([value], parameter)[0]


def project_repo_path(value, user=None, current: str = None, parameter: str = 'repo_path'):
    """
    The project a record (a global data product, a trigger) belongs to: its own folder when
    the request names none or names it, or one of the server's projects; another folder is a
    400. A request's repo_path saved a product's file anywhere (L-124), and moved a trigger
    out of the scheduler's sight, its runs and pipeline locks into that folder (L-146).
    """
    import os

    from mage_ai.settings.platform.constants import project_platform_activated
    from mage_ai.settings.platform.utils import full_paths_for_all_projects
    from mage_ai.settings.repo import get_repo_path

    own = current or get_repo_path(user=user)
    path = project_folder(value, parameter)
    if path is None:
        return own
    projects = {os.path.normpath(own), os.path.normpath(get_repo_path(user=user))}
    if project_platform_activated():
        projects.update(os.path.normpath(p) for p in full_paths_for_all_projects() if p)
    if path not in projects:
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(message=f'{parameter} is the folder of one of the projects.')
        raise ApiError(error)
    return path
