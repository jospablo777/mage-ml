"""
Streamlit, Dash and Shiny apps through MageML's proxy (data_apps.py, server/api/apps.py),
each started as the server starts it: its page under /apps/<name>/, Streamlit's health
check and websocket, a Dash callback, Shiny's websocket. mage-ml[apps] installs them; CI's
unit tests have them.
"""
import json
import shutil
import textwrap
import unittest
from pathlib import Path
from unittest import mock

from tornado.httpclient import HTTPClientError, HTTPRequest
from tornado.testing import AsyncHTTPTestCase, gen_test
from tornado.web import Application
from tornado.websocket import websocket_connect

from mage_ai.apps import data_apps
from mage_ai.server.api.apps import AppProxyHandler
from mage_ai.tests.base_test import DBTestCase

ROUTE = r'/apps/(?P<name>[a-z][a-z0-9_]{0,63})(?P<rest>/.*)?'

APPS = dict(
    st_app=('streamlit', '''
        import streamlit as st

        st.title('Hello from Streamlit')
        st.write('square', 3 * 3)
    '''),
    dash_app=('dash', '''
        from dash import Dash, Input, Output, dcc, html

        app = Dash(__name__)
        app.layout = html.Div([
            html.H1('Hello from Dash'),
            dcc.Input(id='n', type='number', value=3),
            html.Div(id='out'),
        ])


        @app.callback(Output('out', 'children'), Input('n', 'value'))
        def square(n):
            return f'square {int(n or 0) ** 2}'


        if __name__ == '__main__':
            app.run()
    '''),
    shiny_app=('shiny', '''
        from shiny import App, render, ui

        app_ui = ui.page_fluid(ui.h1('Hello from Shiny'), ui.output_text('square'))


        def server(input, output, session):
            @render.text
            def square():
                return 'square 9'


        app = App(app_ui, server)
    '''),
)


def available(framework: str) -> bool:
    return data_apps.installed(framework)


class AppFrameworksTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        # Who may use an app is test_data_apps.py's: here, the frameworks.
        for target, value in (('mage_ai.apps.data_apps.manager', data_apps.AppManager()),
                              ('mage_ai.server.api.apps.REQUIRE_USER_AUTHENTICATION', False),
                              ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', False)):
            patcher = mock.patch(target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(lambda: data_apps.manager.stop_all())
        for folder in (data_apps.APPS_FOLDER, data_apps.STATE_DIR):
            self.addCleanup(shutil.rmtree, Path(self.repo_path, folder), True)
        for name, (framework, code) in APPS.items():
            folder = Path(self.repo_path, data_apps.APPS_FOLDER, name)
            folder.mkdir(parents=True, exist_ok=True)
            (folder / 'app.yaml').write_text(f'framework: {framework}\n')
            (folder / 'app.py').write_text(textwrap.dedent(code))

    def get_app(self):
        return Application([(ROUTE, AppProxyHandler)])

    def get(self, path, **kwargs):
        return self.fetch(path, follow_redirects=False, request_timeout=90, **kwargs)

    def ws_url(self, path):
        return f'ws://127.0.0.1:{self.get_http_port()}{path}'

    def origin(self):
        return {'Origin': f'http://127.0.0.1:{self.get_http_port()}'}

    def assert_closed_without_mageml(self, name, page, socket=None):
        """The app's own port, reached without MageML's proxy (any local user can), refuses:
        an admin-only app's text was read from it with no session (Linux campaign, L-056)."""
        running = data_apps.manager.get(self.repo_path, name)
        # Shiny serves at its root; the proxy takes the app's path off.
        prefix = '' if running.app['framework'] == 'shiny' else data_apps.public_base(name)
        base = f'http://127.0.0.1:{running.port}{prefix}'
        direct = self.fetch(f'{base}{page}', follow_redirects=False, request_timeout=30,
                            raise_error=False)
        self.assertEqual(direct.code, 403, direct.body[:300])
        if socket:
            @gen_test(timeout=60)
            async def refused(self):
                url = base.replace('http://', 'ws://') + socket
                with self.assertRaises(HTTPClientError) as caught:
                    await websocket_connect(HTTPRequest(url))
                self.assertEqual(caught.exception.code, 403)

            refused(self)

    @unittest.skipUnless(available('streamlit'), 'streamlit is not installed')
    def test_streamlit(self):
        page = self.get('/apps/st_app/')
        self.assertEqual(page.code, 200, page.body[:500])
        self.assertIn(b'<div id="root">', page.body)
        health = self.get('/apps/st_app/_stcore/health')
        self.assertEqual((health.code, health.body), (200, b'ok'))

        @gen_test(timeout=60)
        async def stream(self):
            connection = await websocket_connect(
                HTTPRequest(self.ws_url('/apps/st_app/_stcore/stream'),
                            headers=self.origin()),
                subprotocols=['streamlit'],
            )
            self.assertEqual(connection.selected_subprotocol, 'streamlit')
            connection.close()

        stream(self)
        self.assert_closed_without_mageml('st_app', '/_stcore/health', '/_stcore/stream')

    @unittest.skipUnless(available('dash'), 'dash is not installed')
    def test_dash(self):
        page = self.get('/apps/dash_app/')
        self.assertEqual(page.code, 200, page.body[:500])
        # Its scripts are asked for under the app's path.
        self.assertIn(b'<script src="/apps/dash_app/_dash-component-suites/', page.body)
        answer = self.get(
            '/apps/dash_app/_dash-update-component', method='POST',
            headers={'Content-Type': 'application/json'},
            body=json.dumps(dict(
                output='out.children', outputs=dict(id='out', property='children'),
                inputs=[dict(id='n', property='value', value=7)],
                changedPropIds=['n.value'],
            )),
        )
        self.assertEqual(answer.code, 200, answer.body[:500])
        self.assertIn(b'square 49', answer.body)
        self.assert_closed_without_mageml('dash_app', '/')

    @unittest.skipUnless(available('shiny'), 'shiny is not installed')
    def test_shiny(self):
        page = self.get('/apps/shiny_app/')
        self.assertEqual(page.code, 200, page.body[:500])
        self.assertIn(b'Hello from Shiny', page.body)

        @gen_test(timeout=60)
        async def socket(self):
            connection = await websocket_connect(
                HTTPRequest(self.ws_url('/apps/shiny_app/websocket/'), headers=self.origin()),
            )
            connection.close()

        socket(self)
        self.assert_closed_without_mageml('shiny_app', '/', '/websocket/')
