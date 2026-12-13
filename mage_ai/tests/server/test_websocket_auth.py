"""
With authentication on, a WebSocket connection gets the kernel's outputs or a terminal only
once its user is signed in: by the session cookie of its handshake or by a message with a
valid token.
"""
import json
from collections import deque
from types import SimpleNamespace
from unittest.mock import patch

from tornado import gen
from tornado.testing import AsyncHTTPTestCase, gen_test
from tornado.web import Application
from tornado.websocket import websocket_connect

from mage_ai.server.terminal_server import MageTermManager, TerminalWebsocketServer
from mage_ai.server.websocket_server import WebSocketServer

OUTPUT = dict(
    msg_id='m1', data='revenue 1,234', type='text/plain', execution_state='idle',
    execution_metadata=dict(block_uuid='load_orders', pipeline_uuid='orders'),
)


def signed_in(cookie_header):
    return SimpleNamespace(id=1) if 'oauth_token=good' in (cookie_header or '') else None


class WebSocketAuthTest(AsyncHTTPTestCase):
    def setUp(self):
        super().setUp()
        WebSocketServer.clients.clear()
        self.addCleanup(WebSocketServer.clients.clear)
        for target, value in (
            ('mage_ai.server.websocket_server.REQUIRE_USER_AUTHENTICATION', True),
            ('mage_ai.server.terminal_server.REQUIRE_USER_AUTHENTICATION', True),
            ('mage_ai.api.middleware.user_from_cookie', signed_in),
            ('mage_ai.server.terminal_server.has_at_least_editor_role', lambda *a: True),
            ('mage_ai.server.terminal_server.get_project_uuid', lambda: 'p'),
        ):
            patcher = patch(target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def get_app(self):
        self.terms = MageTermManager(shell_command=['bash'], max_terminals=2)
        return Application([
            (r'/websocket/', WebSocketServer),
            (r'/websocket/terminal', TerminalWebsocketServer, {'term_manager': self.terms}),
        ])

    def tearDown(self):
        self.io_loop.run_sync(self.terms.shutdown)
        super().tearDown()

    async def connect(self, path, cookie=None, origin=None):
        url = f'ws://127.0.0.1:{self.get_http_port()}{path}'
        from tornado.httpclient import HTTPRequest

        headers = {'Cookie': cookie} if cookie else {}
        if origin:
            headers['Origin'] = origin
        return await websocket_connect(HTTPRequest(url, headers=headers))

    async def received(self, connection, seconds=0.5):
        try:
            return await gen.with_timeout(self.io_loop.time() + seconds,
                                          connection.read_message())
        except gen.TimeoutError:
            return None

    @gen_test
    async def test_a_connection_that_is_not_signed_in_gets_no_outputs(self):
        stranger = await self.connect('/websocket/')
        await gen.sleep(0.1)
        WebSocketServer.send_message(dict(OUTPUT))
        self.assertIsNone(await self.received(stranger))
        stranger.close()

    @gen_test
    async def test_a_signed_in_connection_gets_the_outputs(self):
        user = await self.connect('/websocket/', cookie='oauth_token=good')
        await gen.sleep(0.1)
        WebSocketServer.send_message(dict(OUTPUT))
        message = json.loads(await self.received(user))
        self.assertIn('revenue 1,234', str(message['data']))
        user.close()

    @gen_test
    async def test_without_authentication_every_connection_gets_the_outputs(self):
        with patch('mage_ai.server.websocket_server.REQUIRE_USER_AUTHENTICATION', False):
            anyone = await self.connect('/websocket/')
            await gen.sleep(0.1)
            WebSocketServer.send_message(dict(OUTPUT))
            self.assertIsNotNone(await self.received(anyone))
            anyone.close()

    @gen_test
    async def test_a_terminal_needs_a_signed_in_editor(self):
        stranger = await self.connect('/websocket/terminal?term_name=admin')
        self.assertIsNone(await self.received(stranger))
        self.assertEqual(self.terms.terminals, {})
        stranger.close()

        editor = await self.connect('/websocket/terminal?term_name=admin',
                                    cookie='oauth_token=good')
        self.assertEqual(json.loads(await self.received(editor, 5)), ['setup', {}])
        self.assertIn('admin', self.terms.terminals)
        editor.close()

    @gen_test
    async def test_a_disabled_terminal_starts_no_shell(self):
        with patch('mage_ai.server.terminal_server.DISABLE_TERMINAL', True):
            editor = await self.connect('/websocket/terminal?term_name=admin',
                                        cookie='oauth_token=good')
            self.assertIsNone(await self.received(editor))
        self.assertEqual(self.terms.terminals, {})
        editor.close()

    @gen_test
    async def test_a_shell_that_exits_as_it_starts_is_reported(self):
        dead = SimpleNamespace(
            clients=[], read_buffer=deque(),
            ptyproc=SimpleNamespace(isalive=lambda: False), kill=lambda: None,
        )

        async def get_terminal_async(name, **kwargs):
            return dead

        with patch.object(self.terms, 'get_terminal_async', get_terminal_async):
            editor = await self.connect('/websocket/terminal?term_name=admin',
                                        cookie='oauth_token=good')
            self.assertEqual(json.loads(await self.received(editor, 5)), ['setup', {}])
            # The connection used to drop here, with no message.
            kind, text = json.loads(await self.received(editor, 5))
            self.assertEqual(kind, 'stdout')
            self.assertIn('exited as it started', text)
            editor.close()

    @gen_test
    async def test_a_reconnected_editor_learns_which_blocks_still_run(self):
        """A run's idle message sent while the editor was disconnected never reached it, and
        the block showed running until the kernel was interrupted (I-125)."""
        WebSocketServer.running_blocks.clear()
        self.addCleanup(WebSocketServer.running_blocks.clear)
        WebSocketServer.send_message(dict(OUTPUT, msg_id='m2', execution_state='busy'))

        with patch('mage_ai.server.websocket_server.REQUIRE_USER_AUTHENTICATION', False):
            editor = await self.connect('/websocket/')
            editor.write_message(json.dumps(dict(running_blocks=True)))
            reply = json.loads(await self.received(editor, 5))
            self.assertEqual(reply['msg_type'], 'running_blocks')
            self.assertEqual([b['uuid'] for b in reply['running_blocks']], ['load_orders'])

            # Asking also joins the editor to the outputs.
            WebSocketServer.send_message(dict(OUTPUT, msg_id='m2'))
            self.assertEqual(json.loads(await self.received(editor))['execution_state'], 'idle')
            self.assertEqual(WebSocketServer.running_blocks, {})
            editor.close()

    @gen_test
    async def test_a_page_on_another_port_cannot_open_the_sockets(self):
        # It sends the editor's cookie with its handshake: SameSite=Strict compares sites,
        # and other ports of the same host are the same site.
        from tornado.httpclient import HTTPClientError

        for path in ('/websocket/', '/websocket/terminal'):
            with self.subTest(path=path):
                with self.assertRaises(HTTPClientError) as refused:
                    await self.connect(path, cookie='oauth_token=good',
                                       origin='http://127.0.0.1:3000')
                self.assertEqual(refused.exception.code, 403)
        self.assertEqual(self.terms.terminals, {})

    @gen_test
    async def test_a_page_of_mage_allowed_origins_opens_the_sockets(self):
        """
        Tornado lets an Origin that matches the Host through by itself and asks check_origin
        about the others only: a check_origin that refused every origin passed the tests,
        which sent the server's own origin or one refused anyway. Here, a UI listed in
        MAGE_ALLOWED_ORIGINS (mutation testing, Linux campaign).
        """
        from tornado.httpclient import HTTPClientError

        listed = 'https://mage.example.com'
        for path in ('/websocket/', '/websocket/terminal?term_name=admin'):
            with self.subTest(path=path):
                with patch.dict('os.environ', {'MAGE_ALLOWED_ORIGINS': listed}):
                    connection = await self.connect(path, cookie='oauth_token=good',
                                                    origin=listed)
                    connection.close()
                with self.assertRaises(HTTPClientError) as refused:
                    await self.connect(path, cookie='oauth_token=good', origin=listed)
                self.assertEqual(refused.exception.code, 403)

    @gen_test
    async def test_the_servers_own_pages_open_the_sockets(self):
        own = f'http://127.0.0.1:{self.get_http_port()}'
        editor = await self.connect('/websocket/', cookie='oauth_token=good', origin=own)
        await gen.sleep(0.1)
        WebSocketServer.send_message(dict(OUTPUT))
        self.assertIsNotNone(await self.received(editor))
