import datetime
import errno
import functools
import importlib
import importlib.util
import inspect
import logging
import typing
from collections import UserList
from typing import Any, Callable, Dict, List, Union

import dateutil.parser
import inflection

from mage_ai import settings
from mage_ai.api.api_context import ApiContext
from mage_ai.api.errors import ApiError
from mage_ai.api.monitors.BaseMonitor import BaseMonitor
from mage_ai.api.operations.constants import (
    COOKIE_PREFIX,
    CREATE,
    DELETE,
    DETAIL,
    FILE_KEY_NAME,
    LIST,
    MAX_PAGE_SIZE,
    META_KEY_FORMAT,
    META_KEY_LIMIT,
    META_KEY_OFFSET,
    READ,
    UPDATE,
    WRITE,
)
from mage_ai.api.parsers.BaseParser import BaseParser
from mage_ai.api.presenters.BasePresenter import CustomDict, CustomList
from mage_ai.api.resources.BaseResource import BaseResource
from mage_ai.api.result_set import ResultSet
from mage_ai.authentication.permissions.constants import EntityName
from mage_ai.data_preparation.models.errors import (
    AlreadyExistsError,
    BlockContentConflictError,
    PipelineNotFoundError,
)
from mage_ai.data_preparation.models.global_hooks.models import (
    GlobalHooks,
    Hook,
    HookCondition,
    HookOperation,
    HookStage,
    HookStrategy,
)
from mage_ai.data_preparation.models.pipeline_changes import PipelineBusyError
from mage_ai.data_preparation.models.project import Project
from mage_ai.data_preparation.models.project.constants import FeatureUUID
from mage_ai.errors.constants import ErrorCode
from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.errors import (
    DoesNotExistError,
    InvalidValueError,
    ValidationError,
)
from mage_ai.settings import REQUIRE_USER_PERMISSIONS
from mage_ai.shared.array import flatten
from mage_ai.shared.environments import is_debug
from mage_ai.shared.hash import ignore_keys, merge_dict
from mage_ai.shared.strings import classify


# Both run for each resource an operation presents, and gave the same answer every time:
# inflection's rules are regular expressions, and a module that is not there (most resources
# have no parser or monitor) was searched for again along the whole import path.
@functools.lru_cache(maxsize=None)
def singularize(name):
    return inflection.singularize(name)


def _json_kind(value: Any) -> str:
    if isinstance(value, list):
        kinds = sorted({_json_kind(item) for item in value if not isinstance(item, list)})
        if kinds and len(kinds) == 1 and value:
            return f'a list of {_PLURAL.get(kinds[0], kinds[0])}'
        return 'a list'
    if isinstance(value, str):
        return 'text'
    if isinstance(value, bool):
        return 'true or false'
    if isinstance(value, (int, float)):
        return 'a number'
    if isinstance(value, dict):
        return 'an object'
    return type(value).__name__


_PLURAL = {'a number': 'numbers', 'an object': 'objects', 'text': 'text',
           'true or false': 'true or false values'}

_JSON_TYPE_NAMES = {
    bool: 'bool',
    dict: 'dict',
    float: 'float',
    int: 'int',
    list: 'list',
}


def _field_of_wrong_type(member: Dict, text: str) -> Union[str, None]:
    """
    The request field whose JSON type an error names: "'int' object has no attribute
    'replace'", "object of type 'int' has no len()", "unhashable type: 'list'". Only the
    types JSON gives that are not text, and only when a field of the request has it.
    """
    for key, value in member.items():
        type_name = _JSON_TYPE_NAMES.get(type(value))
        if not type_name:
            continue
        if (
            f"'{type_name}' object" in text
            or f"type '{type_name}'" in text
            or f"type: '{type_name}'" in text
            # Where a path goes: os.path.join's and os.fspath's (L-133), and int()'s (L-134).
            or (
                ('os.PathLike object, not ' in text or text.startswith('int() argument')) and (
                    text.endswith(f"not '{type_name}'") or text.endswith(f'not {type_name}')
                )
            )
        ):
            return key
    return None


def _field_not_a_number(member: Dict, error: Exception) -> Union[str, None]:
    """
    The request field whose text int() or float() could not read: "invalid literal for
    int() with base 10: 'x'" names the value, and the field is the one that has it. A
    block output's sample_count answered 500 (Linux campaign, L-134).
    """
    import re

    if not isinstance(error, ValueError):
        return None
    found = re.match(
        r"^(?:invalid literal for int\(\) with base \d+|could not convert string to float): "
        r"(.*)$", str(error), re.S)
    if not found:
        return None
    quoted = found.group(1)

    def named(value: str) -> bool:
        # int() quotes at most 200 characters of the text (%.200R): 100,000 characters of
        # sample_count were not matched and answered 500 (L-140).
        text = repr(value)
        return text == quoted or (len(quoted) >= 200 and text.startswith(quoted))

    return next((k for k, v in member.items() if isinstance(v, str) and named(v)), None)


def _field_with_nul(member: Dict, error: Exception) -> Union[str, None]:
    """
    The request field with a NUL character, where the error is a path's ("lstat: embedded
    null character in path"): folders, browser items and pipeline clones answered 500
    (Linux campaign, L-133).
    """
    if not isinstance(error, ValueError) or 'embedded null' not in str(error):
        return None
    return next((k for k, v in member.items() if isinstance(v, str) and '\x00' in v), None)


def _is_enum_lookup(error: Exception) -> bool:
    """A value not among an enum column's values, raised by SQLAlchemy itself or wrapped."""
    cause = getattr(error, 'orig', None) or error
    return isinstance(cause, LookupError) and 'is not among the defined enum values' in str(cause)


def _statement_error_cause(error: Exception) -> Union[Exception, None]:
    """The driver's or SQLAlchemy's own error under a statement that could not bind a value."""
    try:
        from sqlalchemy.exc import IntegrityError, StatementError
    except ImportError:
        return None
    if not isinstance(error, StatementError) or isinstance(error, IntegrityError):
        return None
    return error.orig


def _is_unique_violation(error: Exception) -> bool:
    try:
        from sqlalchemy.exc import IntegrityError
    except ImportError:
        return False
    if not isinstance(error, IntegrityError):
        return False
    text = str(getattr(error, 'orig', error)).lower()
    return 'unique' in text or 'duplicate' in text


def _refused_value(error: Exception) -> Union[str, None]:
    """
    The driver's first line when the database refused a value a write sent: one that does
    not fit its column (class 22: a number out of range, text where a number goes, a string
    too long), a row that breaks a constraint other than a unique one (class 23: not null,
    foreign key, check), an object or list where the column takes a scalar (42804, 42883), or
    a NUL character, which PostgreSQL text cannot hold. These answered 500 with the
    statement's traceback (Linux campaign, L-127). Only the first line: the details can name
    other rows' values.
    """
    try:
        from sqlalchemy.exc import DataError, IntegrityError, ProgrammingError
    except ImportError:
        return None
    if isinstance(error, ValueError) and 'cannot contain NUL (0x00) characters' in str(error):
        return str(error)
    # SQLAlchemy's Boolean type refusing a value while binding it: a run's passed_sla of 'x'
    # or -1 (Linux campaign, L-148).
    cause = getattr(error, 'orig', None)
    if isinstance(cause, (TypeError, ValueError)) and (
        str(cause).startswith('Not a boolean value')
        or str(cause).endswith('is not None, True, or False')
    ):
        return str(cause)
    cause = getattr(error, 'orig', None)
    if isinstance(error, (DataError, IntegrityError)) or (
        isinstance(error, ProgrammingError)
        and getattr(cause, 'pgcode', None) in ('42804', '42883')
    ):
        lines = str(cause if cause is not None else error).strip().splitlines()
        return lines[0] if lines else type(error).__name__
    return None


def _is_enum_value(error: Exception) -> bool:
    """
    A value that is none of an Enum's: Python's own "'x' is not a valid HookStage", raised in
    enum.py. Global hooks answered 500 with it for a resource_type, operation_type, stage or
    condition they do not have (Linux campaign, L-132).
    """
    import os

    if not isinstance(error, ValueError) or ' is not a valid ' not in str(error):
        return False
    trace = error.__traceback__
    while trace is not None and trace.tb_next is not None:
        trace = trace.tb_next
    return trace is not None and os.path.basename(trace.tb_frame.f_code.co_filename) == 'enum.py'


def _git_command_error():
    try:
        from git.exc import GitCommandError
    except ImportError:
        return None
    return GitCommandError


@functools.lru_cache(maxsize=None)
def _optional_class(module_name: str, class_name: str):
    """The class, or None when its module is not there."""
    try:
        return getattr(importlib.import_module(module_name), class_name)
    except ModuleNotFoundError:
        return None


class BaseOperation:
    def __init__(self, **kwargs):
        self.action = kwargs.get('action')
        self.files = kwargs.get('files', {})
        self.pk = kwargs.get('pk')
        self.headers = kwargs.get('headers', {})
        self.meta = kwargs.get('meta', {})
        self.oauth_client = kwargs.get('oauth_client')
        self.oauth_token = kwargs.get('oauth_token')
        self.options = kwargs.get('options', {})
        self.payload = kwargs.get('payload') or {}
        self.payload_mutated = None
        self._query = kwargs.get('query', {}) or {}
        self.remote_ip = kwargs.get('remote_ip')
        self.resource = kwargs.get('resource')
        self.resource_parent = kwargs.get('resource_parent')
        self.resource_parent_id = kwargs.get('resource_parent_id')
        self.user = kwargs.get('user')
        self.context = ApiContext()
        self.__combined_options_attr = None
        self.__presentation_format_attr = None
        self.__updated_options_attr = None
        self.__flags = dict()

    def __check_paging(self) -> None:
        """
        `_limit` and `_offset` as whole numbers within what the database takes: text such
        as `_limit=abc` raised in each resource's int() and answered 500, and a number past
        64 bits failed in SQLite. Text is a 400 that says why; large numbers are capped.
        """
        if not isinstance(self.meta, dict):
            return
        for key in (META_KEY_LIMIT, META_KEY_OFFSET):
            value = self.meta.get(key)
            if isinstance(value, list):
                value = value[-1] if value else None
            if value is None or str(value).strip() == '':
                # Empty reads as not given: left in, each resource's int('') answered 500.
                self.meta.pop(key, None)
                continue
            try:
                number = int(str(value).strip())
            except ValueError:
                error = ApiError(dict(ApiError.RESOURCE_INVALID))
                error.message = f'{key} is a whole number, not {str(value)[:40]!r}.'
                raise error
            if key == META_KEY_OFFSET and number < 0:
                # PostgreSQL refuses a negative OFFSET (500); SQLite reads it as 0.
                number = 0
            if key == META_KEY_LIMIT:
                # At most a page: any limit up to 2^31 listed every record (the runs list
                # with 100,000 runs took 18.9 s). A negative limit is 0: PostgreSQL refuses
                # LIMIT -1 and less (500), and SQLite reads it as no limit.
                number = min(max(number, 0), MAX_PAGE_SIZE)
            self.meta[key] = max(min(number, 2**31 - 1), -(2**31))

    def __check_query_text(self) -> None:
        """
        A NUL character in a query value is a 400: PostgreSQL takes none in text, and lists
        filtered by it (pipeline_uuid, a trigger's name) answered 500 with the traceback.
        """
        for key, values in (self.query or {}).items():
            for value in values if isinstance(values, list) else [values]:
                if isinstance(value, bytes):
                    value = value.decode(errors='replace')
                if isinstance(value, str) and '\x00' in value:
                    error = ApiError(dict(ApiError.RESOURCE_INVALID))
                    error.message = f'The query value of {key} holds a NUL character.'
                    raise error

    def __check_path_ids(self) -> None:
        """
        A NUL character in an id of the path is a 404: no record has one, and PostgreSQL,
        which takes none in text, answered 500 with the traceback where the parent was
        looked up (`/api/pipeline_schedules/%00/pipeline_runs/1`).
        """
        for value in (self.pk, self.resource_parent_id):
            if isinstance(value, str) and '\x00' in value:
                raise ApiError(dict(ApiError.RESOURCE_NOT_FOUND))

    def __check_payload_shape(self) -> None:
        """
        A create or update needs a JSON object, and its resource member (`block` for
        blocks) an object too. A list, text or number there failed deep inside the
        resource (`'str' object has no attribute 'keys'`) and answered 500. A null member
        means the same as none.
        """
        if self.action not in (CREATE, UPDATE):
            return
        if self.payload is None:
            self.payload = {}
        if not isinstance(self.payload, dict):
            error = ApiError(dict(ApiError.RESOURCE_INVALID))
            error.message = f'The request body is a JSON object, not {_json_kind(self.payload)}.'
            raise error
        name = self.__resource_name_singular()
        member = self.payload.get(name)
        if member is None:
            if name in self.payload:
                self.payload[name] = {}
            return
        if not isinstance(member, dict):
            error = ApiError(dict(ApiError.RESOURCE_INVALID))
            error.message = f'{name} is a JSON object, not {_json_kind(member)}.'
            raise error

    def __check_payload_types(self) -> None:
        """Fields of a create or update in the shape the resource declares (payload_types)."""
        if self.action not in (CREATE, UPDATE):
            return
        resource_class = self.__resource_class()
        types = resource_class.payload_types
        member = self.payload.get(self.__resource_name_singular()) or {}
        for key in resource_class.payload_nonempty:
            if key not in member:
                continue
            value = member[key]
            if value is None or (isinstance(value, str) and not value.strip()):
                error = ApiError(dict(ApiError.RESOURCE_INVALID))
                error.message = f'{key} cannot be {"null" if value is None else "blank"}.'
                raise error
        for key, choices in resource_class.payload_choices.items():
            value = member.get(key)
            if value is not None and value not in choices:
                error = ApiError(dict(ApiError.RESOURCE_INVALID))
                error.message = f'{key} is one of {", ".join(choices)}, not {value!r}.'
                raise error
        for key, expected in types.items():
            value = member.get(key)
            if value is None:
                continue
            outer = typing.get_origin(expected) or expected
            inner = (typing.get_args(expected) or (None,))[0]
            if outer is dict and value == []:
                # An empty map, as some clients write it.
                member[key] = {}
                continue
            if not isinstance(value, outer) or (
                inner is not None and not all(isinstance(item, inner) for item in value)
            ):
                shape = {dict: 'an object', list: 'a list', str: 'text', int: 'a number'}[outer]
                if inner is not None:
                    shape = f'a list of {"objects" if inner is dict else "text"}'
                error = ApiError(dict(ApiError.RESOURCE_INVALID))
                error.message = f'{key} is {shape}, not {_json_kind(value)}.'
                raise error

    def __check_create_requirements(self) -> None:
        """The resource's declared needs for a create (BaseResource.create_requires)."""
        if self.action != CREATE:
            return
        resource_class = self.__resource_class()
        if getattr(resource_class.create, '__func__', None) is BaseResource.create.__func__:
            raise ApiError(dict(
                code=405,
                message=f'{self.resource} cannot be created.',
                type='method_not_allowed',
            ))
        parents = resource_class.create_parents
        given = singularize(self.resource_parent) if self.resource_parent else None
        under = resource_class.create_under
        if given and under is not None and given not in [singularize(p) for p in under]:
            parents = under
        if parents and given not in [singularize(parent) for parent in parents]:
            # The same answer as shared/parents.py parent_of, for a create the parser or
            # the resource would have failed on before reaching parent_of.
            kinds = ' or '.join(
                inflection.humanize(singularize(parent)).lower() for parent in parents
            )
            routes = ' or '.join(f'/api/{parent}/<uuid>/{self.resource}' for parent in parents)
            raise ApiError(dict(
                code=400,
                message=f'{inflection.humanize(self.resource)} belong to a {kinds}: {routes}.',
                type='parent_required',
            ))
        member = (self.payload or {}).get(self.__resource_name_singular()) or {}
        for group in resource_class.create_requires:
            # Empty text, lists and objects are no value either: resources read `or`.
            if not any(member.get(key) not in (None, '', [], {}) for key in group):
                error = ApiError(dict(ApiError.RESOURCE_INVALID))
                error.message = f'{" or ".join(group)} is required.'
                raise error

    def __request_error(self, error: Exception) -> Union[ApiError, None]:
        """
        Errors that a create, update or delete raises because of what the request asked
        for, answered as 400 or 404 instead of 500. Each is matched narrowly: a missing
        key must be absent from the request, a TypeError must be about the arguments a
        request field became, and file errors carry the path the request named.
        Anything else stays a 500 and keeps its trace in the server log.
        """
        if self.action in (LIST, DETAIL):
            return self.__query_error(error)
        if self.action not in (CREATE, UPDATE, DELETE):
            return None

        code = None
        message = None
        member = self.payload.get(self.__resource_name_singular()) \
            if isinstance(self.payload, dict) else None
        if not isinstance(member, dict):
            member = {}

        if isinstance(error, KeyError) and len(error.args) == 1:
            key = error.args[0]
            if isinstance(key, str) and key not in member and key not in self.payload:
                code = 400
                message = f'{key} is required.'
        elif isinstance(error, (TypeError, AttributeError)):
            text = str(error)
            if isinstance(error, TypeError) and (
                'unexpected keyword argument' in text
                or 'required positional argument' in text
                or 'required keyword-only argument' in text
                or 'is an invalid keyword argument for' in text
            ):
                code = 400
                message = f'The request has fields this action does not take: {text}'
            elif isinstance(error, AttributeError) and 'has no setter' in text:
                field = next((key for key in member if f"'{key}'" in text), None)
                if field:
                    code = 400
                    message = f'{field} cannot be set.'
            else:
                field = _field_of_wrong_type(member, text)
                if field:
                    code = 400
                    message = (
                        f'{field} has the wrong type ({_json_kind(member[field])}): {text}'
                    )
        elif isinstance(error, OSError) and error.errno in (errno.ENOSPC, errno.EDQUOT):
            # A full disk is not a fault of the server's code: say so, without a traceback.
            # Saves write a new file and rename it, so nothing was changed (I-938).
            code = 507
            where = f' ({error.filename})' if error.filename else ''
            message = ('The disk is full' + where + ': nothing was saved. Free some space '
                       'and try again.')
        elif isinstance(error, OSError) and not isinstance(error, (ConnectionError, TimeoutError)):
            if isinstance(error, FileNotFoundError):
                code = 404
            elif isinstance(error, (FileExistsError, IsADirectoryError, NotADirectoryError)):
                code = 400
            elif error.errno == errno.ENAMETOOLONG:
                code = 400
            if code:
                reason = error.strerror or type(error).__name__
                name = error.filename
                message = f'{reason}: {name}' if name else str(error)
        elif _is_unique_violation(error):
            code = 400
            message = 'A record with these values already exists.'
        elif isinstance(error, InvalidValueError):
            code = 400
            message = str(error)
        elif _optional_class('mage_ai.data_preparation.models.pipeline',
                             'InvalidPipelineError') and isinstance(
            error, _optional_class('mage_ai.data_preparation.models.pipeline',
                                   'InvalidPipelineError'),
        ):
            # A change the pipeline refuses: a block or widget uuid it has, a cycle. It was
            # saved as it was before; the request answered 500 (Linux campaign, L-149).
            code = 400
            message = str(error)
        elif isinstance(error, PipelineBusyError):
            # Another change to the project's pipelines held the lock too long; nothing was
            # changed (pipeline_changes.py, I-933).
            code = 409
            message = str(error)
        elif isinstance(error, ValidationError):
            code = 400
            message = str(getattr(error, 'error', None) or error)
        elif _is_enum_lookup(error):
            code = 400
            message = str(getattr(error, 'orig', None) or error)
        elif _field_not_a_number(member, error):
            code = 400
            message = f'{_field_not_a_number(member, error)} is a number.'
        elif _field_with_nul(member, error):
            code = 400
            message = f'{_field_with_nul(member, error)} has a NUL character.'
        elif _is_enum_value(error):
            code = 400
            message = str(error)
        elif _refused_value(error) is not None:
            code = 400
            message = f'The database refused a value: {_refused_value(error)}'
        elif _statement_error_cause(error) is not None:
            cause = str(_statement_error_cause(error))
            field = _field_of_wrong_type(member, cause)
            if field:
                code = 400
                message = f'{field} has the wrong type ({_json_kind(member[field])}): {cause}'
        elif _optional_class('mage_ai.data_preparation.git', 'GitConflictError') and isinstance(
            error, _optional_class('mage_ai.data_preparation.git', 'GitConflictError'),
        ):
            # A merge, rebase or pull stopped on conflicts and was undone (I-940).
            code = 409
            message = str(error)
        else:
            git_error = _git_command_error()
            if git_error and isinstance(error, git_error):
                code = 400
                detail = (getattr(error, 'stderr', '') or '').strip() or str(error)
                message = f'git: {detail}'

        if code is None:
            return None

        # The view commits when an operation answers with an error and rolls back when it
        # raises. These used to raise; roll back so a half-done write stays undone.
        try:
            db_connection.session.rollback()
        except Exception:
            pass

        logging.getLogger(__name__).warning(
            '%s %s refused with %s: %s: %s', self.action, self.resource, code,
            type(error).__name__, error,
        )
        refused = ApiError(dict(
            ApiError.RESOURCE_NOT_FOUND if code == 404 else ApiError.RESOURCE_INVALID,
        ))
        if code in (409, 507):
            refused.code = code
        refused.message = message
        return refused

    def __query_error(self, error: Exception) -> Union[ApiError, None]:
        """
        Errors a list or a record raises on a value of its query: a number that is none, a
        value an enum lacks, one the database refuses, a pattern that is no regular
        expression, a number too large. Each answered 500 with the traceback (Linux
        campaign, L-161). Matched to a value the query has, as writes are (__request_error);
        anything else still raises.
        """
        import re

        query = {}
        for key, value in (self.query or {}).items():
            query[key] = value[0] if isinstance(value, list) and len(value) == 1 else value

        message = None
        field = _field_not_a_number(query, error)
        if field:
            message = f'{field} is a number.'
        elif isinstance(error, re.error) and getattr(error, 'pattern', None) is not None:
            field = next((k for k, v in query.items() if v == error.pattern), None)
            if field:
                message = f'{field} is not a regular expression: {error}.'
        elif _is_enum_value(error) or _is_enum_lookup(error):
            message = str(getattr(error, 'orig', None) or error)
        elif _refused_value(error) is not None:
            message = f'The database refused a value: {_refused_value(error)}'
        elif isinstance(error, OverflowError) and any(
            isinstance(v, str) and v.strip().lstrip('-').isdigit() and len(v.strip()) > 18
            for v in query.values()
        ):
            message = f'A number of the query is too large: {error}.'
        if message is None:
            return None
        try:
            db_connection.session.rollback()
        except Exception:
            pass
        refused = ApiError(dict(ApiError.RESOURCE_INVALID))
        refused.message = message
        return refused

    async def execute(self):
        db_connection.start_cache()

        presented_init = None
        metadata = None
        result = None
        resource_parent = None

        resource_key = 'resource'
        if LIST == self.action:
            resource_key = 'resources'

        response = {}
        try:
            already_validated = False

            self.__check_paging()
            self.__check_query_text()
            self.__check_path_ids()
            self.__check_payload_shape()
            self.__check_create_requirements()
            self.__check_payload_types()
            try:
                result = await self.__executed_result()
                if self.action in (CREATE, DELETE, UPDATE):
                    # Writes the resource left pending now: an error in them (a value not
                    # among an enum's) surfaced later, while presenting, as a 500.
                    db_connection.session.flush()
            except ApiError:
                raise
            except PipelineNotFoundError as error:
                # A pipeline that is not there, named in the path: 404 (it answered 500).
                not_found = ApiError(dict(ApiError.RESOURCE_NOT_FOUND))
                not_found.message = str(error)
                raise not_found
            except BlockContentConflictError as error:
                raise ApiError(dict(
                    code=ErrorCode.CODE_409.value,
                    errors=error.block_uuids,
                    message=str(error),
                    type='content_conflict',
                ))
            except AlreadyExistsError as error:
                try:
                    db_connection.session.rollback()
                except Exception:
                    pass
                exists = ApiError(dict(
                    code=ErrorCode.CODE_409.value,
                    message=str(error),
                    type='already_exists',
                ))
                exists.exception = str(error)
                raise exists
            except Exception as error:
                refused = self.__request_error(error)
                if refused is None:
                    raise
                raise refused from error
            presented_init = await self.__present_results(result)

            if isinstance(result, ResultSet):
                metadata = result.metadata

            if result:
                if isinstance(result, list) or isinstance(result, ResultSet):
                    sample = result[0]
                else:
                    sample = result
                if hasattr(sample, 'model_options'):
                    if sample.model_options:
                        resource_parent = sample.model_options.get('parent_model')

            results_altered = self.__run_hooks_after(
                condition=HookCondition.SUCCESS,
                metadata=metadata,
                operation_resource=result,
                payload=self.payload_mutated,
                resource_parent=resource_parent,
                **{
                    resource_key: presented_init,
                },
            )

            metadata = results_altered['metadata']
            presented = results_altered[resource_key]

            if isinstance(presented, CustomDict) or isinstance(presented, CustomList):
                already_validated = presented.already_validated

            presented_results = []
            resource_attributes = []

            presented_is_list = issubclass(type(presented), list)
            if presented_is_list:
                presented_results = presented
                resource_attributes = flatten([d.keys() for d in presented])
            else:
                presented_results = [presented]
                resource_attributes = presented.keys()

            resource_attributes = list(set(resource_attributes))

            if issubclass(type(result), list) or issubclass(type(result), UserList):
                results = result
            else:
                results = [result]

            presented_results_count = len(presented_results)
            presented_results_parsed = []
            for idx, res in enumerate(results):
                updated_options = await self.__updated_options()
                policy = self.__policy_class()(res, self.user, **updated_options)

                presented_result = None
                if idx < presented_results_count:
                    presented_result = presented_results[idx]

                if already_validated:
                    presented_results_parsed.append(presented_result)
                    continue

                # Skip this if result has already been validated
                def _build_authorize_attributes(parsed_value: Any, policy=policy) -> Callable:
                    return policy.authorize_attributes(
                        READ,
                        parsed_value.keys(),
                        api_operation_action=self.action,
                    )

                parser = None
                parser_class = self.__parser_class()
                if parser_class:
                    parser = parser_class(
                        resource=res,
                        current_user=self.user,
                        policy=policy,
                        **updated_options,
                    )

                if parser:
                    presented_result_parsed = await parser.parse_read_attributes_and_authorize(
                        presented_result,
                        _build_authorize_attributes,
                        **updated_options,
                    )
                    presented_results_parsed.append(presented_result_parsed)
                else:
                    await policy.authorize_attributes(
                        READ,
                        resource_attributes,
                        api_operation_action=self.action,
                    )
                    presented_results_parsed.append(presented_result)

            response_key = (
                self.resource if LIST == self.action else self.__resource_name_singular()
            )

            if presented_is_list:
                response[response_key] = presented_results_parsed
            else:
                response[response_key] = (
                    presented_results_parsed[0]
                    if len(
                        presented_results_parsed,
                    )
                    >= 1
                    else presented_results_parsed
                )

            response['metadata'] = metadata

            if settings.DEBUG:
                debug_payload = {}
                debug_payload[self.__resource_name_singular()] = merge_dict(
                    self.payload.get(self.__resource_name_singular(), {}),
                    {
                        'file': None,
                    },
                )
                response['debug'] = {
                    'action': self.action,
                    'meta': self.meta,
                    'options': self.options,
                    'payload': merge_dict(self.payload, debug_payload),
                    'pk': self.pk,
                    'presentation_format': self.__presentation_format(),
                    'query': self.query,
                    'resource': self.resource,
                    'resource_parent': self.resource_parent,
                    'resource_parent_id': self.resource_parent_id,
                    'user': {
                        'id': self.user.id if self.user else None,
                    },
                }
            self.__audit('succeeded')
        except ApiError as err:
            self.__audit('refused' if err.code == 403 else 'failed', err.message)
            if (
                getattr(err, 'code', None) == 404
                and getattr(err, 'message', None) == ApiError.RESOURCE_NOT_FOUND['message']
            ):
                err.message = self.__not_found_message()
            if (
                err.code == 403
                and self.user
                and self.user.project_access == 0
                and not self.user.roles
            ):
                if not REQUIRE_USER_PERMISSIONS:
                    err.message = (
                        'You don’t have access to this project. '
                        + 'Please ask an admin or owner for permissions.'
                    )

            results_altered = self.__run_hooks_after(
                condition=HookCondition.FAILURE,
                error=self.__present_error(err),
                metadata=metadata,
                operation_resource=result,
                payload=self.payload_mutated,
                resource_parent=resource_parent,
                **{
                    resource_key: presented_init,
                },
            )
            response['error'] = results_altered['error']

            if settings.DEBUG:
                raise err
        except Exception as err:
            self.__audit('failed', str(err))
            raise
        finally:
            db_connection.stop_cache()

        return response

    def __audit(self, outcome: str, error: str = None) -> None:
        """Writes go to the audit log (orchestration/audit_log.py)."""
        from mage_ai.orchestration import audit_log

        if self.action not in audit_log.WRITE_ACTIONS:
            return
        forwarded = (self.headers or {}).get('X-Forwarded-For') if self.headers else None
        audit_log.record(
            self.action,
            self.resource,
            object_id=self.pk,
            parent=self.resource_parent,
            parent_id=self.resource_parent_id,
            user=self.user,
            payload=self.payload,
            outcome=outcome,
            error=error,
            source_ip=(forwarded.split(',')[0].strip() if forwarded else self.remote_ip),
        )

    @property
    def query(self) -> Dict:
        if not self._query:
            return {}

        query = {}
        for key, values in self._query.items():
            query[key] = values
            if isinstance(values, list):
                arr = []
                for v in values:
                    try:
                        v = v.decode()
                    except (UnicodeDecodeError, AttributeError):
                        pass

                    if 'true' == v:
                        v = True
                    elif 'false' == v:
                        v = False

                    arr.append(v)
                query[key] = arr

        return query

    @query.setter
    def query(self, value):
        self._query = value

    def __run_hooks(
        self,
        operation_type: HookOperation,
        stage: HookStage,
        condition: HookCondition = None,
        error: Dict = None,
        meta: Dict = None,
        metadata: Dict = None,
        operation_resource: Union[BaseResource, Dict, List[BaseResource]] = None,
        payload: Dict = None,
        query: Dict = None,
        resource: Dict = None,
        resource_parent: Any = None,
        resources: List[Dict] = None,
    ) -> List[Hook]:
        if FeatureUUID.GLOBAL_HOOKS not in self.__flags:
            self.__flags[FeatureUUID.GLOBAL_HOOKS] = (
                Project.is_feature_enabled_in_root_or_active_project(
                    FeatureUUID.GLOBAL_HOOKS,
                    context_data=self.context.data,
                    user=self.user,
                )
            )

        if not self.__flags[FeatureUUID.GLOBAL_HOOKS]:
            return None

        operation_types = [operation_type]
        if HookOperation.UPDATE == operation_type:
            operation_types.append(HookOperation.UPDATE_ANYWHERE)

        try:
            resource_parent_dict = None
            if resource_parent and hasattr(resource_parent, '__dict__'):
                resource_parent_dict = resource_parent.__dict__

            global_hooks = GlobalHooks.load_from_file()
            hooks = global_hooks.get_and_run_hooks(
                operation_types,
                EntityName(self.__classified_class()),
                stage,
                conditions=[condition] if condition else None,
                error=error,
                meta=meta,
                metadata=metadata,
                operation_resource=operation_resource,
                payload=payload,
                query=query,
                resource=resource,
                resource_id=self.pk,
                resource_parent=resource_parent_dict,
                resource_parent_id=self.resource_parent_id,
                resource_parent_type=self.__resource_parent_entity_name(),
                resources=resources,
                user=dict(
                    avatar=self.user.avatar,
                    first_name=self.user.first_name,
                    id=self.user.id,
                    last_name=self.user.last_name,
                    username=self.user.username,
                )
                if self.user
                else None,
            )
        except Exception as err:
            if is_debug():
                raise err
            hooks = []

        try:
            if hooks:
                for hook in hooks or []:
                    if hook.status and HookStrategy.RAISE == hook.status.strategy:
                        raise Exception(hook.status.error)

            return hooks
        except Exception as err:
            raise err

    def __run_hooks_after(
        self,
        condition: HookCondition = None,
        error: Dict = None,
        metadata: Dict = None,
        operation_resource: Union[BaseResource, List[BaseResource]] = None,
        payload: Dict = None,
        resource: Dict = None,
        resource_parent: Any = None,
        resources: List[Dict] = None,
    ) -> Union[Dict, List[Dict]]:
        hooks = self.__run_hooks(
            condition=condition,
            error=error,
            meta=self.meta,
            metadata=metadata,
            operation_resource=operation_resource,
            operation_type=HookOperation(self.action),
            payload=payload,
            query=self.query,
            resource=resource,
            resource_parent=resource_parent,
            resources=resources,
            stage=HookStage.AFTER,
        )

        if not hooks:
            return dict(
                error=error,
                metadata=metadata,
                resource=resource,
                resources=resources,
            )

        for hook in hooks or []:
            output = hook.output

            if not output:
                continue

            if output.get('error'):
                error = merge_dict(error, output.get('error') or {})

            if output.get('metadata'):
                metadata = merge_dict(metadata, output.get('metadata') or {})

            if output.get('resource'):
                output_resource = output.get('resource')
                if isinstance(output_resource, dict):
                    resource = CustomDict(merge_dict(resource or {}, output_resource or {}))
                    resource.already_validated = False

        return dict(
            error=error,
            metadata=metadata,
            resource=resource,
            resources=resources,
        )

    def __run_hooks_before(
        self,
        operation_resource: Union[BaseResource, Dict, List[BaseResource]] = None,
        payload: Dict = None,
        resource_parent: Any = None,
        **kwargs,
    ) -> Dict:
        if not payload:
            payload = {}

        hooks = self.__run_hooks(
            operation_type=HookOperation(self.action),
            stage=HookStage.BEFORE,
            meta=self.meta,
            operation_resource=operation_resource,
            payload=payload,
            query=self.query,
            resource_parent=resource_parent,
        )

        if not hooks:
            return payload

        for hook in hooks or []:
            output = hook.output
            if not output:
                continue

            if output.get('meta'):
                value = output.get('meta') or {}
                if isinstance(value, dict):
                    self.meta = merge_dict(self.meta, value)

            if output.get('payload'):
                value = output.get('payload') or {}
                if isinstance(value, dict):
                    payload = merge_dict(payload, value)

            if output.get('query'):
                value = output.get('query') or {}
                if isinstance(value, dict):
                    self.query = merge_dict(self.query, value)

        self.payload_mutated = payload

        return payload

    async def __executed_result(self) -> Union[BaseResource, Dict, List[BaseResource]]:
        if self.action in [CREATE, LIST]:
            return await self.__create_or_index()
        elif self.action in [DELETE, DETAIL, UPDATE]:
            return await self.__delete_show_or_update()

    async def __create_or_index(self) -> Union[BaseResource, Dict, List[BaseResource]]:
        if LIST == self.action and self.resource_parent:
            allowed = self.__resource_class().collection_parents
            if allowed is not None and singularize(self.resource_parent) not in [
                singularize(parent) for parent in allowed
            ]:
                # Before the parent is read or the policy runs: under a parent it is not
                # listed under, a list failed on that parent's model (500, a traceback).
                error = dict(ApiError.RESOURCE_NOT_FOUND)
                error['message'] = (
                    f'{inflection.humanize(self.resource)} are not listed under '
                    f'{inflection.humanize(self.resource_parent).lower()}.')
                raise ApiError(error)
        updated_options = await self.__updated_options()

        operation_resource = (None,)
        payload = None
        if CREATE == self.action:
            payload = self.__payload_for_resource()
            operation_resource = payload
        payload = self.__run_hooks_before(
            operation_resource=operation_resource,
            payload=payload,
            resource_parent=updated_options.get('parent_model'),
            resource_parent_id=self.resource_parent_id,
        )

        policy = self.__policy_class()(None, self.user, **updated_options)
        await policy.authorize_action(self.action)

        parser = None
        parser_class = self.__parser_class()
        if parser_class:
            parser = parser_class(
                resource=None,
                current_user=self.user,
                policy=policy,
                **updated_options,
            )

        if CREATE == self.action:

            def _build_authorize_attributes(parsed_value: Any, policy=policy) -> Callable:
                # The payload's fields are not keyword arguments of the check: one named
                # action (or operation, message) collided with its parameters, a TypeError
                # (500) for every user but the owner (I-911).
                return policy.authorize_attributes(
                    WRITE,
                    parsed_value.keys(),
                )

            if parser:
                payload = await parser.parse_write_attributes_and_authorize(
                    payload,
                    _build_authorize_attributes,
                    **updated_options,
                )
            else:
                await _build_authorize_attributes(payload)

            options = updated_options.copy()
            options.pop('payload', None)

            result = await self.__resource_class().process_create(
                payload,
                self.user,
                result_set_from_external=policy.result_set(),
                **options,
            )

            return result
        elif LIST == self.action:

            def _build_authorize_query(
                parsed_value: Any,
                policy=policy,
                updated_options=updated_options,
                **_kwargs,
            ) -> Callable:
                return policy.authorize_query(
                    parsed_value,
                    **ignore_keys(
                        updated_options,
                        [
                            'query',
                        ],
                    ),
                )

            if parser:
                value_parsed, parser_found, error = await parser.parse_query_and_authorize(
                    self.query,
                    _build_authorize_query,
                    **updated_options,
                )
                self.query = value_parsed
            else:
                await _build_authorize_query(self.query)

            options = updated_options.copy()
            options.pop('meta', None)
            options.pop('query', None)

            return await self.__resource_class().process_collection(
                self.query,
                self.meta,
                self.user,
                result_set_from_external=policy.result_set(),
                **options,
            )

    async def __delete_show_or_update(self) -> BaseResource:
        if self.resource_parent:
            allowed = self.__resource_class().member_parents
            if allowed is not None and singularize(self.resource_parent) not in [
                singularize(parent) for parent in allowed
            ]:
                # As for lists (__create_or_index): before the parent is read.
                error = dict(ApiError.RESOURCE_NOT_FOUND)
                error['message'] = (
                    f'{inflection.humanize(self.resource)} are not found under '
                    f'{inflection.humanize(self.resource_parent).lower()}.')
                raise ApiError(error)
        updated_options = await self.__updated_options()

        if not self.user:
            # Refused, or not, before the record is looked up: the same answer whether it
            # exists (BasePolicy.refuse_without_session).
            self.__policy_class().refuse_without_session(self.action)

        try:
            res = await self.__resource_class().process_member(
                self.pk,
                self.user,
                **updated_options,
            )
        except OverflowError:
            # A numeric id past 64 bits: the database cannot hold it, so no member has it.
            res = None
        except ValueError as error:
            # An id that cannot be one (text for a numeric id, a NUL in a path, a negative
            # process id): no such member. int(), os.lstat and psutil raised, and the API
            # answered 500.
            text = str(error)
            if not any(sign in text for sign in (
                'invalid literal for int()', 'null character', 'null byte',
                'must be a positive integer',
            )):
                raise
            res = None
        if res is None or getattr(res, 'model', True) is None:
            # Not there: 404 here, where member() gave nothing, not an AttributeError later.
            raise ApiError(dict(ApiError.RESOURCE_NOT_FOUND))

        payload = None
        if UPDATE == self.action:
            payload = self.__payload_for_resource()
        payload = self.__run_hooks_before(
            payload=payload,
            operation_resource=res,
        )

        policy = self.__policy_class()(res, self.user, **updated_options)
        await policy.authorize_action(self.action)

        parser = None
        parser_class = self.__parser_class()
        if parser_class:
            parser = parser_class(
                resource=res,
                current_user=self.user,
                policy=policy,
                **updated_options,
            )

        if DELETE == self.action:
            await res.process_delete(**updated_options)
        elif DETAIL == self.action:

            def _build_authorize_query(
                parsed_value: Any,
                policy=policy,
                updated_options=updated_options,
                **_kwargs,
            ) -> Callable:
                return policy.authorize_query(
                    parsed_value,
                    **ignore_keys(
                        updated_options,
                        [
                            'query',
                        ],
                    ),
                )

            if parser:
                value_parsed, parser_found, error = await parser.parse_query_and_authorize(
                    self.query,
                    _build_authorize_query,
                    return_on_first_failure=True,
                    **updated_options,
                )

                if error:
                    if parser_found:
                        self.query = value_parsed
                        res = await self.__resource_class().process_member(
                            self.pk,
                            self.user,
                            **merge_dict(updated_options, dict(query=self.query)),
                        )
                        policy = self.__policy_class()(res, self.user, **updated_options)
                        await policy.authorize_query(
                            self.query,
                            **ignore_keys(
                                updated_options,
                                [
                                    'query',
                                ],
                            ),
                        )
                    else:
                        raise error
            else:
                await _build_authorize_query(self.query)

        elif UPDATE == self.action:

            def _build_authorize_attributes(parsed_value: Any, policy=policy) -> Callable:
                # The payload's fields are not keyword arguments of the check: one named
                # action (or operation, message) collided with its parameters, a TypeError
                # (500) for every user but the owner (I-911).
                return policy.authorize_attributes(
                    WRITE,
                    parsed_value.keys(),
                )

            if parser:
                payload = await parser.parse_write_attributes_and_authorize(
                    payload,
                    _build_authorize_attributes,
                    **updated_options,
                )
            else:
                await _build_authorize_attributes(payload)

            def _build_authorize_query(
                parsed_value: Any,
                policy=policy,
                updated_options=updated_options,
                **_kwargs,
            ) -> Callable:
                return policy.authorize_query(
                    parsed_value,
                    **ignore_keys(
                        updated_options,
                        [
                            'query',
                        ],
                    ),
                )

            if parser:
                value_parsed, parser_found, error = await parser.parse_query_and_authorize(
                    self.query,
                    _build_authorize_query,
                    **updated_options,
                )
                self.query = value_parsed
            else:
                await _build_authorize_query(self.query, **updated_options)

            options = merge_dict(updated_options.copy(), dict(query=self.query))
            options.pop('payload', None)

            await res.process_update(payload, **options)

        return res

    def __present_error(self, error):
        return self.__monitor_class()(
            self.resource,
            self.user,
            error,
            **merge_dict(
                self.__combined_options(),
                dict(
                    operation=self.action,
                    resource_parent_id=self.resource_parent_id,
                    resource_parent=self.resource_parent,
                    resource_id=self.pk,
                ),
            ),
        ).present()

    def __classified_class(self):
        parent_resource_class = self.__resource_parent_class()
        if parent_resource_class:
            child_resource_class = parent_resource_class.get_child_resource_class(self.resource)
            if child_resource_class:
                return child_resource_class.model_name()

        return classify(self.__resource_name_singular())

    def __resource_name_singular(self):
        return singularize(self.resource)

    def __monitor_class(self):
        klass = self.__classified_class()
        return _optional_class(f'mage_ai.api.monitors.{klass}Monitor', f'{klass}Monitor') or \
            BaseMonitor

    def __parser_class(self) -> Union[BaseParser, None]:
        klass = self.__classified_class()
        return _optional_class(f'mage_ai.api.parsers.{klass}Parser', f'{klass}Parser')

    def __required_class(self, package: str, kind: str):
        """
        The resource's policy, presenter or resource class. A name MageML has no resource
        for answers 404: the import failed and answered 500 (`/api/s/1`, `/api/async_bases`).
        A module that is there but fails importing something else stays an error.
        """
        name = f'{self.__classified_class()}{kind}'
        module_name = f'mage_ai.api.{package}.{name}'
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as error:
            if error.name != module_name:
                raise
            module = None
        klass = getattr(module, name, None) if module else None
        if not self.__classified_class() or klass is None:
            error = ApiError(dict(ApiError.RESOURCE_NOT_FOUND))
            error.message = f'MageML has no API resource named {self.resource}.'
            raise error
        return klass

    def __policy_class(self):
        return self.__required_class('policies', 'Policy')

    def __presenter_class(self):
        return self.__required_class('presenters', 'Presenter')

    def __resource_class(self):
        return self.__required_class('resources', 'Resource')

    def __resource_parent_entity_name(self) -> str:
        if self.resource_parent:
            return classify(singularize(self.resource_parent))

    def __resource_parent_class(self):
        entity_name = self.__resource_parent_entity_name()
        if entity_name:
            return getattr(
                importlib.import_module('mage_ai.api.resources.{}Resource'.format(entity_name)),
                '{}Resource'.format(entity_name),
            )

    async def __parent_model(self):
        if self.resource_parent_id:
            parent_resource_class = self.__resource_parent_class()
            if parent_resource_class:
                try:
                    model = parent_resource_class.get_model(
                        self.resource_parent_id,
                        context_data=self.context.data,
                        query=self.query,
                        resource_class=self.__resource_class(),
                        resource_id=self.pk,
                        user=self.user,
                    )
                    if inspect.isawaitable(model):
                        model = await model
                    return model
                except DoesNotExistError:
                    raise ApiError(ApiError.RESOURCE_NOT_FOUND)

    def __not_found_message(self) -> str:
        """What was not found, for an error raised with the generic "Record not found."."""
        def name(resource: str) -> str:
            return inflection.humanize(inflection.singularize(resource or 'record'))

        what = name(self.resource)
        if self.pk is not None:
            what = f'{what} {self.pk}'
        if self.resource_parent and self.resource_parent_id is not None:
            what = f'{what} of {name(self.resource_parent).lower()} {self.resource_parent_id}'
        return f'{what} was not found.'

    def __combined_options(self):
        if not self.__combined_options_attr:
            self.__combined_options_attr = {
                'context': self.context,
                'context_data': self.context.data,
                'meta': self.meta,
                'options': self.options,
                'payload': self.payload,
                'query': self.query,
            }
        return self.__combined_options_attr

    def __payload_for_resource(self):
        payload = self.payload.get(self.__resource_name_singular(), {})

        if self.files and self.files.get(FILE_KEY_NAME):
            payload_prev = ignore_keys(self.payload, [FILE_KEY_NAME])
            payload[FILE_KEY_NAME] = self.files.get(FILE_KEY_NAME)
            payload.update(payload_prev)

        for key in self.__resource_class().datetime_keys:
            value = payload.get(key)
            if value is not None and not isinstance(value, (str, datetime.date)):
                refused = ApiError(dict(ApiError.RESOURCE_INVALID))
                refused.message = f'{key} is a date as text, not {_json_kind(value)}.'
                raise refused
            if payload.get(key) is not None:
                if type(payload[key]) is str:
                    try:
                        payload[key] = dateutil.parser.parse(payload[key])
                    except (OverflowError, ValueError) as error:
                        refused = ApiError(dict(ApiError.RESOURCE_INVALID))
                        refused.message = f'{key} is not a date: {payload[key][:40]!r} ({error}).'
                        raise refused

        # Inject any cookies declared by the resource into the payload
        # - expecting a list of cookie names
        # - payload keys are contructed as COOKIE_PREFIX + <cookie_name>
        cookie_names = self.__resource_class().cookie_names
        if len(cookie_names) > 0:
            # Parse cookies
            cookies = None
            cookie_header = self.headers.get('Cookie')
            if cookie_header is not None:
                from http.cookies import SimpleCookie

                cookies = SimpleCookie()
                cookies.load(cookie_header)
            # Handle each cookie:
            # - remove any matching name from incoming payload, for security
            # - inject cookie values (if available)
            for cookie_name in cookie_names:
                payload_key = COOKIE_PREFIX + cookie_name
                payload.pop(payload_key, None)
                cookie = None
                if cookies is not None:
                    cookie = cookies.get(cookie_name)
                if cookie is not None:
                    payload[payload_key] = cookie.value

        return payload

    async def __present_results(self, results):
        updated_options = await self.__updated_options()
        data = updated_options.copy()
        data.update({'format': self.__presentation_format()})
        return await self.__presenter_class().present_resource(results, self.user, **data)

    def __presentation_format(self):
        if not self.__presentation_format_attr:
            self.__presentation_format_attr = (self.meta or {}).get(META_KEY_FORMAT, self.action)
        return self.__presentation_format_attr

    async def __updated_options(self):
        if not self.__updated_options_attr:
            self.__updated_options_attr = self.__combined_options().copy()
            self.__updated_options_attr.update({
                'api_operation_action': self.action,
                'oauth_client': self.oauth_client,
                'oauth_token': self.oauth_token,
                'parent_model': await self.__parent_model(),
            })
            self.__updated_options_attr.update(self.headers)
        return self.__updated_options_attr
