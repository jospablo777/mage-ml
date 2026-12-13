"""
Data apps answer MageML's proxy only. An app listens on a port of 127.0.0.1, which any local
user can reach; MageML's proxy checks the sign-in and the app's role, the app nothing, so an
admin-only app's pages and websocket answered anyone on the host (L-056).

Each start gets a random secret, in the app process's environment (MAGE_APP_SECRET, which
other users cannot read); the launcher takes it out before the app's code runs, and the proxy
sends it on every request and websocket (X-Mage-App-Secret). A request without it gets 403,
a websocket is closed before it opens.
"""
import hmac
import os

HEADER = 'X-Mage-App-Secret'
ENV = 'MAGE_APP_SECRET'
REFUSAL = b'This app opens through MageML.'


def take_secret() -> str:
    """The app's secret, removed from os.environ so the processes the app starts do not get it."""
    return os.environ.pop(ENV, '')


def allowed(given, secret: str) -> bool:
    if isinstance(given, str):
        given = given.encode()
    return hmac.compare_digest(given or b'', secret.encode())


class SecretGate:
    """ASGI middleware: HTTP requests and websockets without the app's secret are refused."""

    def __init__(self, app, secret: str):
        self.app = app
        self.secret = secret

    async def __call__(self, scope, receive, send):
        if scope.get('type') in ('http', 'websocket'):
            headers = dict(scope.get('headers') or [])
            if not allowed(headers.get(HEADER.lower().encode(), b''), self.secret):
                if scope['type'] == 'http':
                    await send({'type': 'http.response.start', 'status': 403,
                                'headers': [(b'content-type', b'text/plain')]})
                    await send({'type': 'http.response.body', 'body': REFUSAL})
                else:
                    await send({'type': 'websocket.close', 'code': 1008})
                return
        await self.app(scope, receive, send)
