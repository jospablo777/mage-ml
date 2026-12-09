"""
Which browser pages may act with the session cookie. SameSite=Strict keeps the cookie from
other sites only: pages on another port or subdomain are the same site, so the WebSockets
and cookie-signed writes also check the page's origin.
"""
import os
from typing import FrozenSet, Optional
from urllib.parse import urlsplit

ALLOWED_ORIGINS_ENV_VAR = 'MAGE_ALLOWED_ORIGINS'
SAFE_METHODS = frozenset({'GET', 'HEAD', 'OPTIONS'})


def _normalized(origin: str) -> str:
    return origin.strip().rstrip('/').lower()


def allowed_origins() -> FrozenSet[str]:
    return frozenset(
        _normalized(origin)
        for origin in (os.getenv(ALLOWED_ORIGINS_ENV_VAR) or '').split(',')
        if origin.strip()
    )


def _same_origin(origin: str, host: str) -> bool:
    try:
        page = urlsplit(origin)
        server = urlsplit(f'//{host}')
        page_port, server_port = page.port, server.port
    except ValueError:
        return False
    if not page.hostname or page.hostname != server.hostname:
        return False
    if server_port is None:
        # A proxy that sets Host to its name alone (nginx's $host) leaves the port out.
        return True
    default = {'http': 80, 'https': 443}.get(page.scheme)
    return (page_port or default) == server_port


def origin_allowed(origin: Optional[str], host: str) -> bool:
    """
    No Origin is a client other than a browser page; a page's origin must be the server's
    own or listed in MAGE_ALLOWED_ORIGINS. `null` (sandboxed frames, local files) is refused.
    """
    if origin is None or origin == '':
        return True
    if origin == 'null':
        return False
    return _same_origin(origin, host or '') or _normalized(origin) in allowed_origins()


def refusal_message(origin: str) -> str:
    return (
        f'This request came from a page at {origin}, which is not this MageML server. '
        'Pages on other addresses may not act with your sign-in. If MageML is served at '
        f'that address (behind a proxy that changes the Host header), add it to '
        f'{ALLOWED_ORIGINS_ENV_VAR}.'
    )
