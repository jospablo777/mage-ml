"""
Network cuts for connector tests: a Toxiproxy proxy in front of a compose service, and a cut
that resets every connection through it for a while, the way a dropped network, a failover
or a load balancer's idle reset does. Connectors are pointed at the proxy's port; what they
must do through a cut is retry and finish with every row once, or fail saying why.

Tests that use it run one at a time (the `toxiproxy` xdist group, conftest.py): they share
the proxy's port.
"""
import json
import os
import subprocess
import threading
import time
import urllib.request
import uuid
from contextlib import contextmanager

# The proxy listens on 8666 in its container, published on this port.
PROXY_PORT = int(os.getenv('MAGE_TEST_TOXIPROXY_PROXY_PORT', '18666'))
# Retries quick enough for a test: the defaults wait 1 s and double up to 30 s.
FAST_RETRIES = dict(MAGE_SINGER_RETRY_SECONDS='0.2', MAGE_SINGER_RETRIES='8')


def _call(url: str, method: str, path: str, body=None):
    request = urllib.request.Request(
        f'{url}{path}', method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={'Content-Type': 'application/json'},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read()


@contextmanager
def proxied(toxiproxy_url: str, upstream: str, rate_kb: int = None):
    """A proxy to `upstream` (a compose service, `mongodb:27017`): yields its name and the
    host and port connectors use. `rate_kb` holds the answers to that many KB a second, so
    a read lasts long enough for a cut on any machine (CI's read 100,000 documents before
    a cut half a second in)."""
    name = f'cut_{uuid.uuid4().hex[:8]}'
    _call(toxiproxy_url, 'POST', '/proxies', dict(
        name=name, listen='0.0.0.0:8666', upstream=upstream, enabled=True))
    if rate_kb:
        _call(toxiproxy_url, 'POST', f'/proxies/{name}/toxics', dict(
            name='rate_downstream', type='bandwidth', stream='downstream',
            attributes=dict(rate=rate_kb)))
    try:
        yield name, '127.0.0.1', PROXY_PORT
    finally:
        _call(toxiproxy_url, 'DELETE', f'/proxies/{name}')


# The kinds of cut: connections reset both ways (a dropped network), or answers lost on
# the way back while requests still arrive (the server did the work, the client never hears).
CUTS = {
    'reset': [('reset_peer', 'downstream'), ('reset_peer', 'upstream')],
    'lost_answers': [('timeout', 'downstream')],
}


def cut(toxiproxy_url: str, proxy: str, after: float, lasting: float,
        kind: str = 'reset') -> threading.Thread:
    """After `after` seconds, cuts every connection through the proxy, new ones too, for
    `lasting` seconds. The thread's `done` event is set once the cut ended."""
    done = threading.Event()

    def run():
        time.sleep(after)
        names = []
        try:
            for toxic_type, stream in CUTS[kind]:
                toxic = f'{toxic_type}_{stream}'
                _call(toxiproxy_url, 'POST', f'/proxies/{proxy}/toxics', dict(
                    name=toxic, type=toxic_type, stream=stream, attributes=dict(timeout=0)))
                names.append(toxic)
            time.sleep(lasting)
        finally:
            for toxic in names:
                _call(toxiproxy_url, 'DELETE', f'/proxies/{proxy}/toxics/{toxic}')
            done.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.done = done
    thread.start()
    return thread


def run_through_cut(command, toxiproxy_url: str, proxy: str, after: float = 0.5,
                    lasting: float = 1.0, timeout: float = 600, env=None, kind: str = 'reset',
                    when: str = None):
    """Runs a connector's command while the network is cut once; the finished process and
    whether the cut happened while it ran. With `when`, the cut starts `after` seconds after
    the first output line containing it (a batch about to be written), not after the start."""
    environment = dict(os.environ, **FAST_RETRIES, **(env or {}))
    if when is None:
        thread = cut(toxiproxy_url, proxy, after, lasting, kind)
        started = time.monotonic()
        result = subprocess.run([str(part) for part in command], capture_output=True,
                                text=True, timeout=timeout, env=environment)
        took = time.monotonic() - started
        thread.join()
        return result, took > after
    process = subprocess.Popen([str(part) for part in command], stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, env=environment)
    out, thread = [], None
    for line in process.stdout:
        out.append(line)
        if thread is None and when in line:
            thread = cut(toxiproxy_url, proxy, after, lasting, kind)
    error = process.stderr.read()
    process.wait(timeout=timeout)
    if thread is not None:
        thread.join()
    result = subprocess.CompletedProcess(process.args, process.returncode, ''.join(out), error)
    return result, thread is not None
