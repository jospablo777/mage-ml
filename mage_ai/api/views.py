import json
from functools import reduce
from typing import Dict, List, Optional, Tuple, Union

import simplejson

from mage_ai.api.file_executor import run_file_work
from mage_ai.api.logging import debug, error, info, warning
from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import CREATE, DELETE, DETAIL, LIST, UPDATE
from mage_ai.services.tracking.metrics import increment, timing
from mage_ai.shared.dates import utc_now
from mage_ai.shared.parsers import encode_complex


def _end_transaction(commit: bool) -> None:
    """
    Ends the request's database transaction (I-466). A request that only read left it open
    on the server's thread, and SQLite kept serving that thread the snapshot it began with,
    so pages showed a completed run as running. A failed request rolls back what it did not
    commit.
    """
    from mage_ai.orchestration.db import db_connection

    session = db_connection.session
    if session is None or not session().in_transaction():
        return
    try:
        if commit:
            session.commit()
        else:
            session.rollback()
    except Exception:
        session.rollback()


async def execute_operation(
    handler,
    resource: str,
    pk: Union[None, int, str] = None,
    child: str = None,
    child_pk: Union[None, int, str] = None,
) -> None:
    request = handler.request
    user_id = 'N/A' if request.current_user is None else request.current_user.id

    tags = dict(
        child=child,
        child_pk=child_pk,
        pk=pk,
        resource=resource,
        user_id=user_id,
    )
    start_time = utc_now()

    meta = __meta(request)
    http_error_codes = (meta or {}).get('_http_error_codes', False)

    if request.error:
        return __render_error(
            handler,
            request.error,
            http_error_codes=http_error_codes,
            **tags,
        )

    try:
        action, options = __determine_action(request, child=child, child_pk=child_pk, pk=pk)
        payload = __payload(request)
    except ValueError as err:
        # A body that is not JSON (or not UTF-8) is the client's mistake: 400, not 500.
        return __render_error(
            handler,
            dict(
                code=400,
                errors=[],
                message=f'The request body is not valid JSON: {str(err)[:200]}',
                type='record_invalid',
            ),
            http_error_codes=http_error_codes,
            **tags,
        )
    try:
        base_operation = BaseOperation(
            action=action,
            files=request.files,
            headers=request.headers,
            meta=meta,
            oauth_client=request.oauth_client,
            oauth_token=request.oauth_token,
            options=options,
            payload=payload,
            pk=child_pk or pk,
            query=__query(request),
            remote_ip=getattr(request, 'remote_ip', None),
            resource=child or resource,
            resource_parent=resource if child else None,
            resource_parent_id=pk if child else None,
            user=request.current_user,
        )
        response = await base_operation.execute()
        _end_transaction(commit=True)
    except Exception as err:
        _end_transaction(commit=False)
        __log_error(
            request,
            err,
            **tags,
        )
        raise err

    end_time = utc_now()

    error_response = response.get('error', None)
    if error_response:
        return __render_error(handler, error_response, http_error_codes=http_error_codes, **tags)

    info(
        'Action: {} {} {} {} {}'.format(
            action,
            child or resource,
            child_pk or pk,
            resource if child else '',
            pk if child else '',
        )
    )
    api_time = end_time.timestamp() - start_time.timestamp()
    info(f'Latency: {api_time:.4f} seconds')
    tags = dict(
        action=action,
        resource=child or resource,
        resource_id=child_pk or pk,
        resource_parent=resource if child else None,
        resource_parent_id=pk if child else None,
    )
    timing('api.time', api_time, tags)
    timing('sql.time', api_time, tags)

    # A sign-in sets the HttpOnly session cookie; a sign-out clears it (I-25).
    from mage_ai.authentication import session_cookie

    session_cookie.apply(handler, child or resource, action, response)

    if action == LIST and resource == 'files':
        body = await run_file_work(
            simplejson.dumps,
            response,
            default=encode_complex,
            ignore_nan=True,
        )
    else:
        body = simplejson.dumps(
            response,
            default=encode_complex,
            ignore_nan=True,
        )
    handler.write(body)


def __determine_action(
    request,
    child: str = None,
    child_pk: Union[None, int, str] = None,
    pk: Union[None, int, str] = None,
) -> Tuple[str, str]:
    if 'DELETE' == request.method:
        return (DELETE, __parse_request_body(request))

    if 'GET' == request.method:
        if pk and child and child_pk:
            return (DETAIL, request.query_arguments)
        elif pk and child and not child_pk:
            return (LIST, request.query_arguments)
        elif pk and not child:
            return (DETAIL, request.query_arguments)
        elif not pk:
            return (LIST, request.query_arguments)

    if 'POST' == request.method:
        return (CREATE, __parse_request_body(request))

    if 'PUT' == request.method:
        return (UPDATE, __parse_request_body(request))


def __meta(request) -> Dict:
    def _build(obj: Dict, key: str):
        obj[key] = request.query_arguments.get(key)
        return obj

    meta_init = reduce(_build, __meta_keys(request), {})
    meta = {}
    for k, v in meta_init.items():
        if type(v) is not list:
            v = [v]

        arr = []
        for val in v:
            try:
                val = val.decode()
            except (UnicodeDecodeError, AttributeError):
                pass
            arr.append(val)

        if len(arr) >= 2:
            meta[k] = arr
        else:
            meta[k] = arr[0]

    return meta


def __meta_keys(request) -> List[str]:
    return list(filter(lambda x: x[0] == '_', [k for k in request.query_arguments.keys()]))


def __payload(request) -> Dict:
    if 'Content-Type' in request.headers and 'multipart/form-data' in request.headers.get(
        'Content-Type'
    ):
        parts = request.body.decode('utf-8', 'ignore').split('\r\n')
        idx = parts.index('Content-Disposition: form-data; name="json_root_body"')
        json_root_body = parts[idx + 2]

        return json.loads(json_root_body)

    return __parse_request_body(request)


def __parse_request_body(request) -> Dict:
    payload = {}

    if request.body_arguments and len(request.body_arguments) >= 1:
        payload = request.body_arguments
    elif request.body:
        if type(request.body) is str:
            payload = json.loads(request.body)
        else:
            payload = json.loads(request.body.decode())

    return payload


def __query(request) -> Dict:
    meta_keys = __meta_keys(request)
    query_arg = dict(request.query_arguments)

    def _build(obj, key):
        value = query_arg.get(key)
        if obj.get(key) and isinstance(obj[key], list):
            obj[key].append(value)
        else:
            obj[key] = value
        return obj

    return reduce(_build, request.query_arguments.keys() - meta_keys, {})


def __render_error(handler, error: Dict, http_error_codes: Optional[bool] = None, **kwargs):
    __log_error(handler.request, error, **kwargs)

    error_code = 200

    if error is not None and http_error_codes:
        error_code = error.get('code', 500)
        handler.set_status(error_code) if error_code else None

    handler.write(
        dict(
            error=error,
            status=error_code,
        )
    )


def __log_error(
    request,
    err: Dict,
    child: str = None,
    child_pk: str = None,
    pk: str = None,
    resource: str = None,
    user_id: str = None,
):
    debug(f'Access token: {request.oauth_token}')
    # A refusal (4xx) is the request's fault and answered as it should be: one warning line.
    # Every 404 and 403 was two ERROR lines, which buried the server's real errors.
    code = err.get('code') if isinstance(err, dict) else None
    server_fault = not isinstance(code, int) or code >= 500
    if server_fault and request.current_user is not None:
        error(f'Current user: {request.current_user.id}')

    endpoint = resource
    if pk:
        endpoint += '/{}'.format(pk)
        if child:
            endpoint += '/{}'.format(child)
            if child_pk:
                endpoint += '/{}'.format(child_pk)

    (error if server_fault else warning)(
        '[{}] [{}] {} /{} [user: {}]: {}'.format(
            utc_now(),
            'ERROR' if server_fault else 'REFUSED',
            request.method,
            endpoint,
            user_id,
            err,
        )
    )

    increment(
        'api.error',
        tags=dict(
            endpoint=endpoint,
            error=err['type'] if isinstance(err, dict) else type(err).__name__,
            resource=resource,
        ),
    )
