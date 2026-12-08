"""
What keeps a data app's pages from the reader's MageML session (G7).

An app is served at /apps/<name>/ on MageML's own address: its scripts are same-origin with
the editor and the API, and the browser sends the reader's session cookie (HttpOnly, so
scripts cannot read it) with each of their requests. Without more, an app written by an
editor and opened by an admin could call the API as that admin.

The proxy (server/api/apps.py) adds to every answer of the app:

- Content-Security-Policy: the page connects (fetch, XHR, websockets, EventSource,
  beacons), frames, posts forms and starts workers only under /apps/<name>/ on this host,
  and with the origins its app.yaml lists in `allow`; no plugins.
- Cross-Origin-Opener-Policy: same-origin. A window the app opens on the editor or the API,
  and the editor's window that opened the app, are out of the app's reach.

It drops the headers an app could use to act on the whole origin (DROPPED), and the app's
Set-Cookie of MageML's session cookie.

A redirect from the app to another path of this host passes only for a page the browser
opens (Sec-Fetch-Mode navigate, Sec-Fetch-Dest document) with GET, or one the browser turns
into a GET (301, 302, 303). The policy checks a redirect's host, not its path: a fetch of
/apps/<name>/x answered with a redirect to /api/... would read the API as the reader.

Left open while apps share MageML's origin: an app can open another app's page in a window
and read it, as a reader who may use both; and the origin's localStorage is shared. A host
of its own for apps (MAGE_APPS_HOST, planned) closes both.
"""
import re
from typing import Iterable, List, Optional
from urllib.parse import unquote, urljoin, urlparse

# Answer headers that act on the whole origin, not on the app's pages.
DROPPED = {
    'alt-svc',  # where the browser connects for the host
    'clear-site-data',  # signs the reader out of MageML
    'cross-origin-opener-policy',  # replaced by ours
    'nel', 'report-to', 'reporting-endpoints',  # reports of the origin's requests
    'service-worker-allowed',  # a service worker for every path of the host
    'strict-transport-security',  # https only for the whole host
}
ALLOW_ENTRY = re.compile(
    r'^(https?|wss?)://(\*\.)?[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*(:\d{1,5})?/?$'
)
HOST = re.compile(r'^[A-Za-z0-9.\-]+(:\d{1,5})?$|^\[[0-9A-Fa-f:.]+\](:\d{1,5})?$')
COOP = 'same-origin'
NONE = "'none'"


def check_allow(entries) -> List[str]:
    """app.yaml's allow: origins such as https://api.mapbox.com or https://*.example.com."""
    if entries is None:
        return []
    if not isinstance(entries, list):
        raise ValueError('allow is a list of origins, such as https://api.example.com.')
    checked = []
    for entry in entries:
        text = str(entry).strip()
        if not ALLOW_ENTRY.match(text):
            raise ValueError(
                f'allow: {text!r} is not an origin (scheme://host[:port], such as '
                'https://api.example.com or https://*.example.com).'
            )
        checked.append(text.rstrip('/'))
    return checked


def hosts(request_host: str, forwarded_host: Optional[str] = None) -> List[str]:
    """The host as the browser sees it: the request's, and a proxy's X-Forwarded-Host."""
    found = []
    for value in (request_host, (forwarded_host or '').split(',')[0]):
        value = (value or '').strip().lower()
        if value and HOST.match(value) and value not in found:
            found.append(value)
    return found


def _hostname(host: str) -> str:
    if host.startswith('['):
        return host[:host.index(']') + 1]
    return host.rsplit(':', 1)[0] if ':' in host else host


def _same_host(pattern: str, names: Iterable[str]) -> bool:
    """Whether an allow entry's host covers one of MageML's own host names."""
    host = urlparse(pattern).hostname or ''
    for name in names:
        name = name.strip('[]')
        if host == name or (host.startswith('*.') and name.endswith(host[1:])):
            return True
    return False


def policy(request_hosts: List[str], base: str, allow: List[str] = ()) -> str:
    """The Content-Security-Policy of an app's answers. base: /apps/<name>, the server's
    base path included."""
    names = {_hostname(h) for h in request_hosts}
    # An entry naming MageML's own host would open every path of it again.
    extra = [a for a in allow if not _same_host(a, names)]
    web_extra = [a for a in extra if a.startswith('http')]
    page = [f'{scheme}://{host}{base}/' for host in request_hosts
            for scheme in ('http', 'https')]
    sockets = [f'{scheme}://{host}{base}/' for host in request_hosts
               for scheme in ('ws', 'wss')]

    def directive(name: str, sources: List[str]) -> str:
        return f'{name} {" ".join(sources) or NONE}'

    return '; '.join([
        directive('connect-src', page + sockets + extra),
        directive('frame-src', page + web_extra + ['blob:', 'data:']),
        directive('form-action', page + web_extra),
        directive('worker-src', page + ['blob:']),
        "object-src 'none'",
    ])


def keeps_header(name: str, value: str, session_cookie: str) -> bool:
    lower = name.lower()
    if lower in DROPPED:
        return False
    if lower == 'set-cookie':
        return value.split('=', 1)[0].strip() != session_cookie
    return True


def _inside(path: str, base: str) -> bool:
    decoded = unquote(path)
    if '\\' in decoded or any(part in ('.', '..') for part in decoded.split('/')):
        return False
    return decoded == base or decoded.startswith(f'{base}/')


def may_redirect(location: str, request_url: str, request_hosts: List[str], base: str,
                 method: str, code: int, fetch_mode: Optional[str],
                 fetch_dest: Optional[str]) -> bool:
    """Whether the app's redirect passes to the browser (see the module's notes)."""
    target = urlparse(urljoin(request_url, location))
    names = {_hostname(h).strip('[]') for h in request_hosts}
    if target.scheme not in ('http', 'https', '') or (target.hostname or '') not in names:
        return True
    if _inside(target.path or '/', base):
        return True
    opens_page = fetch_mode == 'navigate' and fetch_dest == 'document'
    return opens_page and (method in ('GET', 'HEAD') or code in (301, 302, 303))
