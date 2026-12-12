"""
A stand-in for a Streamlit, Dash or Shiny process in the data apps tests: it answers every
path with what it received, as JSON, and echoes websocket messages.

    python fake_app_fixtures.py PORT [--exit-at-once]
"""
import json
import sys

import tornado.gen
import tornado.ioloop
import tornado.web
import tornado.websocket


class Echo(tornado.web.RequestHandler):
    async def _slow(self):
        self.write(b'first part;')
        await self.flush()
        await tornado.gen.sleep(3)
        self.write(b'second part')

    async def _answer(self):
        if self.request.path.endswith('/slow'):
            return await self._slow()
        if self.request.path.endswith('/big'):
            size = int(self.get_argument('mb')) * 1024 * 1024
            self.set_header('Content-Type', 'application/octet-stream')
            self.set_header('Content-Length', str(size))
            chunk = b'x' * (1024 * 1024)
            for _ in range(size // len(chunk)):
                self.write(chunk)
            return
        if self.request.path.endswith('/away'):
            # A redirect to MageML's API, as a hostile app would answer a fetch.
            self.set_status(int(self.get_argument('code', '302')))
            self.set_header('Location', self.get_argument('to', '/api/statuses'))
            return
        if self.request.path.endswith('/origin-headers'):
            # Headers that act on the whole origin, which the proxy drops.
            for name, value in (
                ('Service-Worker-Allowed', '/'), ('Clear-Site-Data', '"cookies"'),
                ('Strict-Transport-Security', 'max-age=31536000'), ('Alt-Svc', 'clear'),
                ('NEL', '{"report_to": "x", "max_age": 1}'), ('Report-To', '{}'),
                ('Reporting-Endpoints', 'x="https://elsewhere.example/r"'),
                ('Cross-Origin-Opener-Policy', 'unsafe-none'),
                ('Content-Security-Policy', "img-src 'self'"),
            ):
                self.set_header(name, value)
            self.add_header('Set-Cookie', 'oauth_token=planted; Path=/')
            self.add_header('Set-Cookie', 'app_c=3; Path=/')
            return self.write('ok')
        if self.request.path.endswith('/redirect'):
            port = self.request.host.split(':')[-1]
            return self.redirect(f'http://127.0.0.1:{port}{self.request.path[:-9]}/landed')
        self.add_header('Set-Cookie', 'app_a=1; Path=/')
        self.add_header('Set-Cookie', 'app_b=2; Path=/')
        self.write(dict(
            method=self.request.method, path=self.request.path, query=self.request.query,
            body=self.request.body.decode(), cookie=self.request.headers.get('Cookie'),
            forwarded_host=self.request.headers.get('X-Forwarded-Host'),
            forwarded_prefix=self.request.headers.get('X-Forwarded-Prefix'),
            authorization=self.request.headers.get('Authorization'),
        ))

    get = post = put = patch = delete = _answer


class Socket(tornado.websocket.WebSocketHandler):
    def check_origin(self, origin):
        return True

    def select_subprotocol(self, subprotocols):
        return subprotocols[0] if subprotocols else None

    def open(self, *args):
        self.write_message(json.dumps(dict(
            opened=self.request.path, protocol=self.selected_subprotocol,
            cookie=self.request.headers.get('Cookie'),
        )))

    def on_message(self, message):
        self.write_message(message, binary=isinstance(message, bytes))


def main():
    port = int(sys.argv[1])
    if '--exit-at-once' in sys.argv:
        print('the app failed: ModuleNotFoundError: no module named sales', flush=True)
        sys.exit(1)
    application = tornado.web.Application([(r'.*/socket', Socket), (r'.*', Echo)])
    # The line first: the server takes the app as started once its port accepts, and a test
    # reads the log then. Printed after listen(), a busy runner showed an empty log.
    print(f'listening on {port}', flush=True)
    application.listen(port, address='127.0.0.1')
    tornado.ioloop.IOLoop.current().start()


if __name__ == '__main__':
    main()
