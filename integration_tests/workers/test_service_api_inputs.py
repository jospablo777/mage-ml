"""
An exported service's HTTP API under input it should refuse: odd ids (path traversal, NUL,
5,000 characters, emoji, SQL), bodies that are not JSON or not the right JSON, a 10 MB body,
bad query values, and no token. Every answer is below 500, a missing token is 401, and the
service is healthy afterwards: what a service exposed in an office network gets sooner or
later.
"""
import json
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

from integration_tests.exported_services import (
    RUST_BUILD_TIMEOUT,
    TOKEN,
    RunningService,
    service_binary,
)
from integration_tests.postgres.test_sql_block_matrix import build

ODD_IDS = ['nonexistent', '../../etc/passwd', '%00', 'x' * 5000, 'é😀', "'; DROP TABLE runs;--",
           '..', '.', ' ']
BODIES = [None, b'{', b'null', b'[]', b'"text"', b'{"variables": 5}', b'{"variables": []}',
          b'{"variables": {"n": {"deep": [1, {"x": null}]}}}', b'\xff\xfe\x00',
          json.dumps({'variables': {'a': 'x' * 900_000}}).encode()]
QUERIES = ['limit=-1', 'limit=abc', 'limit=1e99', 'offset=-5', 'status=nope', 'block=%00',
           'limit=99999999999999999999']


def request(port, method, path, body=None, token=TOKEN, content_type='application/json'):
    headers = {'Content-Type': content_type}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    req = urllib.request.Request(f'http://127.0.0.1:{port}{path}', data=body, method=method,
                                 headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code
    except (urllib.error.URLError, ConnectionError) as error:
        # No answer at all: a client cannot tell this from a crash.
        return f'no answer: {error}'


def oversized(port, path):
    """The status of a request that declares a 10 MB body and sends none of it: the service
    must refuse it from its headers (413), not read 10 MB first."""
    import socket

    with socket.create_connection(('127.0.0.1', port), timeout=30) as connection:
        connection.sendall((f'POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n'
                            f'Authorization: Bearer {TOKEN}\r\n'
                            'Content-Type: application/json\r\n'
                            'Content-Length: 10000000\r\n\r\n').encode())
        answer = connection.recv(200).decode(errors='replace')
    return int(answer.split()[1]) if answer.startswith('HTTP/') else answer


def stalled(port, path):
    """The status of a request whose client sends 10 of the 100 bytes it declared, then
    nothing: refused (408) after the service's read limit, the connection freed."""
    import socket

    with socket.create_connection(('127.0.0.1', port), timeout=30) as connection:
        connection.sendall((f'POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n'
                            f'Authorization: Bearer {TOKEN}\r\n'
                            'Content-Type: application/json\r\n'
                            'Content-Length: 100\r\n\r\n{"variable').encode())
        answer = connection.recv(200).decode(errors='replace')
    return int(answer.split()[1]) if answer.startswith('HTTP/') else answer


def half_headers_closed(port, within):
    """Whether the service closes a connection whose client sent half a header line and
    then nothing, within `within` seconds (it held it with no end)."""
    import socket

    with socket.create_connection(('127.0.0.1', port), timeout=within) as connection:
        connection.sendall(b'GET /v1/runs HTTP/1.1\r\nHost: 127.0.')
        try:
            # An answer (hyper's error) or the close: either way not left open.
            connection.recv(200)
            return True
        except (TimeoutError, socket.timeout):
            return False
        except ConnectionResetError:
            return True


@pytest.fixture
def service(mage_project, tmp_path):
    from mage_ai.pipeline_services import export

    pipeline = build(mage_project, [dict(uuid='load', type='data_loader', code='''
        @data_loader
        def load(*args, **kwargs):
            return [{'n': kwargs.get('n', 1)}]
    ''')])
    captured = export.capture(mage_project, [pipeline], name='robust')
    directory = export.write(captured, str(tmp_path / 'service'), force=True)
    running = RunningService(service_binary(), directory, tmp_path / 'data',
                             MAGE_SERVICE_BODY_READ_SECONDS='2',
                             MAGE_SERVICE_HEADER_READ_SECONDS='2')
    running.start()
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            running.get('/healthz')
            break
        except OSError:
            time.sleep(0.25)
    yield running, pipeline
    running.stop()


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_odd_input_gets_an_answer_below_500_and_the_service_stays_up(service):
    running, pipeline = service
    port = running.port
    paths = [('GET', p) for p in ('/v1/pipelines', '/v1/runs', '/v1/models', '/v1/rollouts',
                                  '/v1/snapshot', '/v1/streams', '/metrics')]
    for odd in ODD_IDS:
        quoted = urllib.parse.quote(odd, safe='')
        paths += [
            ('GET', f'/v1/runs/{quoted}'), ('GET', f'/v1/runs/{quoted}/logs'),
            ('GET', f'/v1/runs/{quoted}/output'), ('POST', f'/v1/runs/{quoted}/cancel'),
            ('GET', f'/v1/audit/{quoted}'), ('GET', f'/v1/audit/{quoted}/verify'),
            ('GET', f'/v1/streams/{quoted}'), ('GET', f'/v1/streams/{quoted}/tap'),
            ('GET', f'/v1/streams/{quoted}/state/{quoted}'),
            ('POST', f'/v1/streams/{quoted}/savepoints'),
            ('POST', f'/v1/rollouts/{quoted}/{quoted}'),
            ('POST', f'/v1/pipelines/{quoted}/runs'),
        ]
    for query in QUERIES:
        paths += [('GET', f'/v1/runs?{query}'), ('GET', f'/v1/runs/1/output?{query}')]
    answers = {}
    for method, path in paths:
        answers[(method, path[:80])] = request(port, method, path,
                                               b'{}' if method == 'POST' else None)
    for body in BODIES:
        for path in (f'/v1/pipelines/{pipeline}/runs', '/v1/control'):
            answers[('POST', f'{path} {body[:20] if body else body}')] = request(
                port, 'POST', path, body)
    answers[('POST', 'form body')] = request(port, 'POST', f'/v1/pipelines/{pipeline}/runs',
                                             b'n=1', content_type='text/plain')
    for path in (f'/v1/pipelines/{pipeline}/runs', '/v1/control'):
        answers[('POST', f'{path} 10 MB declared')] = oversized(port, path)
        assert answers[('POST', f'{path} 10 MB declared')] == 413
    assert half_headers_closed(port, within=10)
    started = time.monotonic()
    assert stalled(port, f'/v1/pipelines/{pipeline}/runs') == 408
    assert time.monotonic() - started < 10
    failures = {key: status for key, status in answers.items()
                if isinstance(status, str) or status >= 500}
    assert failures == {}, failures
    # No token, or a wrong one: refused, never served.
    for path in ('/v1/runs', f'/v1/pipelines/{pipeline}/runs', '/v1/snapshot'):
        method = 'POST' if path.endswith('/runs') and 'pipelines' in path else 'GET'
        assert request(port, method, path, b'{}' if method == 'POST' else None,
                       token=None) == 401, path
        assert request(port, method, path, b'{}' if method == 'POST' else None,
                       token='wrong') == 401, path
    # Still up, and a good request still works.
    assert running.process.poll() is None
    assert running.get('/healthz')
    run = running.post(f'/v1/pipelines/{pipeline}/runs?wait=60', {'variables': {'n': 3}})
    assert run['status'] == 'completed', run
