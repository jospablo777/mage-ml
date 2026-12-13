"""
/apps/<name>/...: a data app (mage_ai/apps/data_apps.py) for signed-in users whose role the
app allows, its HTTP requests and websockets proxied to the app's process, which starts on
the first request.

What reaches the app: the request as sent, without MageML's session cookie (the app never
sees the reader's token) and with X-Forwarded-* set; Shiny, which knows no base path, gets
the path without /apps/<name>. A websocket from another site is refused: the browser sends
a SameSite=Strict cookie with it anyway in some cases, so the origin is checked as well.

What reaches the browser: the app's answer, with the headers of mage_ai/apps/isolation.py
that keep its page's scripts from using the reader's session on the rest of MageML.

Signing in is as for reports (server/api/reports.py): a page opened without the session
cookie reloads once from this origin, then goes to sign-in and back.
"""
import time
from typing import Optional
from urllib.parse import quote, urlparse

import tornado.web
import tornado.websocket
from tornado.httpclient import AsyncHTTPClient, HTTPClientError, HTTPRequest

from mage_ai.apps import gate, isolation
from mage_ai.apps.data_apps import public_base as isolation_base
from mage_ai.server.api.constants import COOKIE_OAUTH_TOKEN
from mage_ai.server.origin import origin_allowed
from mage_ai.settings import REQUIRE_USER_AUTHENTICATION

CHECKED = 'signed_in_checked'
HOP_BY_HOP = {
    'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer',
    'transfer-encoding', 'upgrade', 'content-length', 'host',
}
# Websocket messages.
MAX_BODY_BYTES = 512 * 1024 * 1024
# HTTP answers stream through: a download as large as an app serves.
STREAM_LIMIT_BYTES = 1 << 40
REQUEST_TIMEOUT_SECONDS = 300


def without_session_cookie(cookie_header: str) -> str:
    parts = [p.strip() for p in (cookie_header or '').split(';') if p.strip()]
    return '; '.join(p for p in parts if p.split('=', 1)[0].strip() != COOKIE_OAUTH_TOKEN)


class AppProxyHandler(tornado.websocket.WebSocketHandler):
    SUPPORTED_METHODS = ('GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS')

    def initialize(self, **kwargs):
        self.running = None
        self.backend = None
        self.offered = []

    # ------------------------------------------------------------ who, and which app

    def _is_websocket(self) -> bool:
        return self.request.headers.get('Upgrade', '').lower() == 'websocket'

    def _page(self, code: int, title: str, text: str, refresh: Optional[str] = None) -> None:
        import html

        self.set_status(code)
        self.set_header('Content-Type', 'text/html; charset=utf-8')
        self.set_header('Cache-Control', 'no-store')
        meta = f'<meta http-equiv="refresh" content="0;url={html.escape(refresh)}">' \
            if refresh else ''
        self.finish(
            f'<!DOCTYPE html><html><head><meta charset="utf-8">{meta}'
            f'<title>{html.escape(title)}</title></head><body style="font-family: sans-serif;'
            f' margin: 48px"><h1>{html.escape(title)}</h1><p style="white-space: pre-wrap">'
            f'{html.escape(text)}</p></body></html>'
        )

    def _sign_in(self) -> None:
        if self.request.method != 'GET' or self._is_websocket():
            self.set_status(401)
            return self.finish('Sign in to use this app.')
        path = self.request.path
        if not self.get_argument(CHECKED, None):
            return self._page(401, 'Opening the app', 'Checking that you are signed in.',
                              refresh=f'{path}?{CHECKED}=1')
        prefix = path[:path.rindex('/apps/')]
        self.redirect(f'{prefix}/sign-in?redirect_url={quote(path, safe="")}')

    async def prepare(self):
        from mage_ai.apps import data_apps, reports
        from mage_ai.settings.repo import get_repo_path

        name = self.path_kwargs['name']
        user = None
        if REQUIRE_USER_AUTHENTICATION:
            from mage_ai.api.middleware import user_from_cookie

            try:
                user = user_from_cookie(self.request.headers.get('Cookie', ''))
            except Exception:
                user = None
            if user is None:
                return self._sign_in()

        self.repo = get_repo_path(user=user)
        try:
            app = data_apps.load(self.repo, name)
        except data_apps.AppError:
            app = None
        # The same answer for an app the user may not use as for a missing one.
        if app is None or not reports.may_read(user, app):
            return self._page(404, 'App not found', f'No app {name} you can use.')
        # From the raw path: the route's groups are percent-decoded, and the app must get
        # what the browser sent (%2F stays %2F).
        path = self.request.path
        rest = path[path.index(f'/apps/{name}') + len(f'/apps/{name}'):]
        if rest == '' and not self._is_websocket():
            # /apps/<name> without the slash: the app's relative URLs need it.
            query = f'?{self.request.query}' if self.request.query else ''
            return self.redirect(f'{self.request.path}/{query}')
        fresh_page = self.request.method == 'GET' and rest == '/' and not self._is_websocket()
        try:
            self.running = await data_apps.manager.ensure(self.repo, app, fresh_page=fresh_page)
        except data_apps.AppBusy as error:
            return self._page(503, 'Too many apps running', str(error))
        except data_apps.AppError as error:
            return self._page(502, f'App {name} did not start', str(error))
        except Exception as error:
            return self._page(502, f'App {name} did not start',
                              f'{type(error).__name__}: {error}')
        self.app = app
        self.strips = app['framework'] in data_apps.STRIPS_PREFIX
        self.forward_path = rest if self.strips else data_apps.public_base(name) + rest

    def _forward_headers(self) -> dict:
        headers = {k: v for k, v in self.request.headers.get_all()
                   if k.lower() not in HOP_BY_HOP and k.lower() != 'cookie'
                   and k.lower() != gate.HEADER.lower()
                   and not k.lower().startswith('sec-websocket')}
        cookie = without_session_cookie(self.request.headers.get('Cookie', ''))
        if cookie:
            headers['Cookie'] = cookie
        headers['X-Forwarded-Host'] = self.request.host
        headers['X-Forwarded-Proto'] = self.request.protocol
        headers['X-Forwarded-For'] = self.request.remote_ip or ''
        if self.strips:
            from mage_ai.apps.data_apps import public_base

            headers['X-Forwarded-Prefix'] = public_base(self.app['name'])
        headers[gate.HEADER] = self.running.secret
        return headers

    def _app_url(self, scheme: str) -> str:
        query = f'?{self.request.query}' if self.request.query else ''
        return f'{scheme}://127.0.0.1:{self.running.port}{self.forward_path or "/"}{query}'

    # ------------------------------------------------------------ HTTP

    async def get(self, *args, **kwargs):
        if self._is_websocket():
            return await super().get(*args, **kwargs)
        await self._proxy()

    async def head(self, *args, **kwargs):
        await self._proxy()

    async def post(self, *args, **kwargs):
        await self._proxy()

    async def put(self, *args, **kwargs):
        await self._proxy()

    async def patch(self, *args, **kwargs):
        await self._proxy()

    async def delete(self, *args, **kwargs):
        await self._proxy()

    async def options(self, *args, **kwargs):
        await self._proxy()

    async def _proxy(self) -> None:
        """The request to the app, its answer streamed back as it comes: an app's large
        download is not held whole in the server's memory."""
        from tornado import httputil

        method = self.request.method
        body = self.request.body if method in ('POST', 'PUT', 'PATCH') or \
            (self.request.body and method in ('DELETE', 'OPTIONS')) else None
        state = dict(code=None, reason=None, headers=httputil.HTTPHeaders(), sent=False,
                     refused=False)

        def on_header(line: str) -> None:
            if line.startswith('HTTP/'):
                start = httputil.parse_response_start_line(line.strip())
                # A 100 Continue comes before the real answer: start over.
                state.update(code=start.code, reason=start.reason,
                             headers=httputil.HTTPHeaders())
            elif line.strip():
                state['headers'].parse_line(line)

        def send_headers(code, reason, headers) -> None:
            if state['sent']:
                return
            state['sent'] = True
            location = headers.get('Location')
            if location is not None and not self._may_redirect(self._local(location), code):
                state['refused'] = True
                return self._page(
                    502, f'App {self.app["name"]} redirected outside its address',
                    f'The app answered with a redirect to {self._local(location)}, outside '
                    f'{isolation_base(self.app["name"])}/. Apps redirect a page the browser '
                    'opens, not a request of their scripts, to the rest of MageML.')
            self.set_status(code, reason)
            self.clear_header('Content-Type')
            for header, value in headers.get_all():
                if header.lower() in HOP_BY_HOP or \
                        not isolation.keeps_header(header, value, COOKIE_OAUTH_TOKEN):
                    continue
                if header.lower() == 'location':
                    value = self._local(value)
                self.add_header(header, value)
            self._isolate()

        def on_chunk(chunk: bytes) -> None:
            send_headers(state['code'], state['reason'], state['headers'])
            if method != 'HEAD' and not state['refused']:
                self.write(chunk)
                self.flush()

        request = HTTPRequest(
            self._app_url('http'), method=method, headers=self._forward_headers(), body=body,
            follow_redirects=False, decompress_response=False,
            request_timeout=REQUEST_TIMEOUT_SECONDS, allow_nonstandard_methods=True,
            header_callback=on_header, streaming_callback=on_chunk,
        )
        # An instance of its own: AsyncHTTPClient() is shared per event loop, and keeps the
        # settings of whoever made it first (a 100 MB body limit by default).
        client = AsyncHTTPClient(force_instance=True, max_body_size=STREAM_LIMIT_BYTES)
        try:
            response = await client.fetch(request, raise_error=False)
        except HTTPClientError as error:
            response = error.response
        except OSError as error:
            if not state['sent']:
                return self._page(502, f'App {self.app["name"]} did not answer', str(error))
            response = None
        finally:
            client.close()
        if response is None and not state['sent']:
            return self._page(502, f'App {self.app["name"]} did not answer', 'No response.')
        self.running.last_used = time.time()
        if response is not None and not state['sent']:
            send_headers(response.code, response.reason, response.headers)
        if not state['refused']:
            self.finish()

    def _hosts(self):
        return isolation.hosts(self.request.host, self.request.headers.get('X-Forwarded-Host'))

    def _isolate(self) -> None:
        """The app's page keeps to its own address (mage_ai/apps/isolation.py)."""
        # Added beside the app's own policy, if any: the browser applies each.
        self.add_header('Content-Security-Policy', isolation.policy(
            self._hosts(), isolation_base(self.app['name']), self.app.get('allow') or []))
        self.set_header('Cross-Origin-Opener-Policy', isolation.COOP)

    def _may_redirect(self, location: str, code: int) -> bool:
        request = self.request
        return isolation.may_redirect(
            location, f'{request.protocol}://{request.host}{request.path}', self._hosts(),
            isolation_base(self.app['name']), request.method, code,
            request.headers.get('Sec-Fetch-Mode'), request.headers.get('Sec-Fetch-Dest'))

    def _local(self, location: str) -> str:
        """A redirect to the app's own address, as the browser reaches it."""
        parsed = urlparse(location)
        if parsed.hostname in ('127.0.0.1', 'localhost') and parsed.port == self.running.port:
            path = parsed.path
            if self.strips:
                from mage_ai.apps.data_apps import public_base

                path = public_base(self.app['name']) + path
            return path + (f'?{parsed.query}' if parsed.query else '')
        return location

    # ------------------------------------------------------------ websockets

    def check_origin(self, origin: str) -> bool:
        return origin_allowed(origin, self.request.host)

    def select_subprotocol(self, subprotocols):
        self.offered = list(subprotocols)
        return subprotocols[0] if subprotocols else None

    async def open(self, *args, **kwargs):
        from tornado.websocket import websocket_connect

        headers = self._forward_headers()
        headers['Origin'] = f'http://127.0.0.1:{self.running.port}'
        try:
            self.backend = await websocket_connect(
                HTTPRequest(self._app_url('ws'), headers=headers,
                            request_timeout=REQUEST_TIMEOUT_SECONDS),
                on_message_callback=self._from_app,
                subprotocols=self.offered or None,
                max_message_size=MAX_BODY_BYTES,
            )
        except Exception:
            self.close(1011, 'The app refused the connection.')
            return
        self.running.sessions += 1
        self.running.last_used = time.time()

    def _from_app(self, message) -> None:
        if message is None:
            if self.ws_connection is not None:
                self.close()
            return
        try:
            self.write_message(message, binary=isinstance(message, bytes))
        except tornado.websocket.WebSocketClosedError:
            pass

    async def on_message(self, message):
        if self.backend is None:
            return
        self.running.last_used = time.time()
        try:
            await self.backend.write_message(message, binary=isinstance(message, bytes))
        except tornado.websocket.WebSocketClosedError:
            self.close()

    def on_close(self):
        if self.backend is not None:
            self.backend.close()
            self.backend = None
            self.running.sessions = max(0, self.running.sessions - 1)
            self.running.last_used = time.time()
