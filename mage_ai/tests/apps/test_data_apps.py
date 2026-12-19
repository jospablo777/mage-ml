"""
Data apps (mage_ai/apps/data_apps.py, server/api/apps.py): an app started on its first
request and proxied at /apps/<name>/ to signed-in users with its role, HTTP and websockets,
without MageML's session cookie; refused from another site, stopped when idle, at most
MAX_RUNNING at once, restarted for newer data. A small Tornado server stands in for the
framework (fake_app_fixtures.py).
"""
import json
import os
import shutil
import signal
import sys
import time
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, quote, urlparse

import yaml
from tornado.httpclient import HTTPRequest
from tornado.testing import AsyncHTTPTestCase, gen_test
from tornado.web import Application
from tornado.websocket import WebSocketClientConnection, websocket_connect

from mage_ai.apps import data_apps
from mage_ai.authentication.oauth2 import encode_token, generate_access_token
from mage_ai.orchestration.db.models.oauth import Oauth2Application, Role
from mage_ai.server.api.apps import AppProxyHandler, without_session_cookie
from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user

FAKE = str(Path(__file__).with_name('fake_app_fixtures.py'))
ROUTE = r'/apps/(?P<name>[a-z][a-z0-9_]{0,63})(?P<rest>/.*)?'


def fake_command(app, port, base):
    extra = ['--exit-at-once'] if app['name'] == 'broken_app' else []
    return [sys.executable, FAKE, str(port), *extra], {}


class AppProxyTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        for target, value in (
            ('mage_ai.server.api.apps.REQUIRE_USER_AUTHENTICATION', True),
            ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True),
            ('mage_ai.apps.data_apps.command', fake_command),
            ('mage_ai.apps.data_apps.installed', lambda framework: True),
            ('mage_ai.apps.data_apps.manager', data_apps.AppManager()),
        ):
            patcher = mock.patch(target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(lambda: data_apps.manager.stop_all())
        for folder in (data_apps.APPS_FOLDER, data_apps.STATE_DIR):
            self.addCleanup(shutil.rmtree, Path(self.repo_path, folder), True)
        for name, framework, role in (('sales_app', 'streamlit', 'viewer'),
                                      ('board_app', 'dash', 'admin'),
                                      ('shiny_app', 'shiny', 'viewer'),
                                      ('broken_app', 'streamlit', 'viewer')):
            folder = Path(self.repo_path, data_apps.APPS_FOLDER, name)
            folder.mkdir(parents=True, exist_ok=True)
            (folder / 'app.yaml').write_text(yaml.safe_dump(dict(framework=framework,
                                                                 role=role)))
            (folder / 'app.py').write_text('# the fake server stands in for it\n')
        Role.create_default_roles()
        self.viewer = create_user(roles_new=[Role.get_role('Viewer')])

    def get_app(self):
        return Application([(ROUTE, AppProxyHandler)])

    def get_http_client(self):
        from tornado.httpclient import AsyncHTTPClient

        # The test's own client reads past Tornado's default 100 MB.
        return AsyncHTTPClient(force_instance=True, max_body_size=1 << 31)

    def cookie(self, user):
        client = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID) or \
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        token = generate_access_token(user, client)
        return f'oauth_token={encode_token(token.token, token.expires)}'

    def call(self, path, user=None, **kwargs):
        headers = dict(kwargs.pop('headers', {}))
        if user is not None:
            headers['Cookie'] = '; '.join(filter(None, [self.cookie(user),
                                                        headers.get('Cookie')]))
        return self.fetch(path, headers=headers, follow_redirects=False, **kwargs)

    def test_a_reader_reaches_the_app_without_mages_session(self):
        response = self.call('/apps/sales_app/page%2Fone?x=1', self.viewer,
                             headers={'Cookie': 'app_pref=dark'})
        self.assertEqual(response.code, 200, response.body)
        seen = json.loads(response.body)
        # The browser's path, base included, as sent (%2F kept).
        self.assertEqual(seen['path'], '/apps/sales_app/page%2Fone')
        self.assertEqual(seen['query'], 'x=1')
        # The app's own cookies pass; MageML's session does not.
        self.assertEqual(seen['cookie'], 'app_pref=dark')
        self.assertEqual(seen['forwarded_host'], f'127.0.0.1:{self.get_http_port()}')
        self.assertEqual(response.headers.get_list('Set-Cookie'),
                         ['app_a=1; Path=/', 'app_b=2; Path=/'])
        posted = json.loads(self.call('/apps/sales_app/_dash-update', self.viewer,
                                      method='POST', body='{"n": 7}').body)
        self.assertEqual((posted['method'], posted['body']), ('POST', '{"n": 7}'))
        self.assertEqual(data_apps.manager.status(self.repo_path, 'sales_app')['state'],
                         'running')

    def test_shiny_gets_paths_without_the_base_and_redirects_come_back_under_it(self):
        seen = json.loads(self.call('/apps/shiny_app/session/1', self.viewer).body)
        self.assertEqual(seen['path'], '/session/1')
        self.assertEqual(seen['forwarded_prefix'], '/apps/shiny_app')
        moved = self.call('/apps/shiny_app/x/redirect', self.viewer)
        self.assertEqual(moved.code, 302)
        self.assertEqual(moved.headers['Location'], '/apps/shiny_app/x/landed')
        moved = self.call('/apps/sales_app/x/redirect', self.viewer)
        self.assertEqual(moved.headers['Location'], '/apps/sales_app/x/landed')

    def test_a_large_download_streams_through(self):
        # Answers were held whole in memory, and over Tornado's default 100 MB refused.
        response = self.call('/apps/sales_app/files/big?mb=110', self.viewer,
                             request_timeout=120)
        self.assertEqual(response.code, 200)
        self.assertEqual(len(response.body), 110 * 1024 * 1024)
        self.assertEqual(response.headers['Content-Type'], 'application/octet-stream')

    @gen_test(timeout=30)
    async def test_an_answer_reaches_the_reader_as_the_app_sends_it(self):
        import time as clock

        started = clock.monotonic()
        arrivals = []
        response = await self.http_client.fetch(
            HTTPRequest(self.get_url('/apps/sales_app/slow'),
                        headers={'Cookie': self.cookie(self.viewer)},
                        streaming_callback=lambda chunk: arrivals.append(
                            (clock.monotonic() - started, chunk))),
            raise_error=False,
        )
        self.assertEqual(response.code, 200)
        self.assertEqual(b''.join(c for _, c in arrivals), b'first part;second part')
        # The first part came before the app finished (3 s later): it was not held.
        first = next(t for t, c in arrivals if c)
        self.assertLess(first, arrivals[-1][0] - 2)

    def test_the_app_root_needs_its_slash(self):
        response = self.call('/apps/sales_app?a=1', self.viewer)
        self.assertEqual(response.code, 302)
        self.assertEqual(response.headers['Location'], '/apps/sales_app/?a=1')

    def test_who_may_use_an_app(self):
        admin = create_user(roles_new=[Role.get_role('Admin')])
        nobody = create_user()
        self.assertEqual(self.call('/apps/board_app/', self.viewer).code, 404)
        self.assertEqual(self.call('/apps/board_app/', admin).code, 200)
        self.assertEqual(self.call('/apps/no_app/', admin).code, 404)
        self.assertEqual(self.call('/apps/sales_app/', nobody).code, 404)
        # Nothing started for refused requests.
        self.assertEqual(data_apps.manager.status(self.repo_path, 'sales_app')['state'],
                         'stopped')

        first = self.call('/apps/sales_app/')
        self.assertEqual(first.code, 401)
        self.assertIn(b'/apps/sales_app/?signed_in_checked=1', first.body)
        second = self.call('/apps/sales_app/?signed_in_checked=1')
        self.assertEqual(second.code, 302)
        location = urlparse(second.headers['Location'])
        self.assertEqual(location.path, '/sign-in')
        self.assertEqual(parse_qs(location.query)['redirect_url'], ['/apps/sales_app/'])
        self.assertEqual(self.call('/apps/sales_app/api', method='POST', body='{}').code, 401)

    def test_an_apps_page_keeps_to_its_own_address(self):
        # G7: the app runs on MageML's origin, so the browser sends the reader's session
        # with its scripts' requests. Its answers say where those may go.
        response = self.call('/apps/sales_app/', self.viewer)
        host = f'127.0.0.1:{self.get_http_port()}'
        policies = response.headers.get_list('Content-Security-Policy')
        self.assertEqual(len(policies), 1)
        directives = dict(d.split(' ', 1) for d in policies[0].split('; '))
        self.assertEqual(directives['connect-src'].split(), [
            f'http://{host}/apps/sales_app/', f'https://{host}/apps/sales_app/',
            f'ws://{host}/apps/sales_app/', f'wss://{host}/apps/sales_app/'])
        self.assertEqual(directives['object-src'], "'none'")
        for name in ('frame-src', 'form-action', 'worker-src'):
            self.assertIn(f'http://{host}/apps/sales_app/', directives[name])
        self.assertEqual(response.headers['Cross-Origin-Opener-Policy'], 'same-origin')

    def test_an_app_cannot_set_headers_for_the_whole_origin(self):
        response = self.call('/apps/sales_app/origin-headers', self.viewer)
        self.assertEqual(response.code, 200)
        for name in ('Service-Worker-Allowed', 'Clear-Site-Data', 'Strict-Transport-Security',
                     'Alt-Svc', 'NEL', 'Report-To', 'Reporting-Endpoints'):
            self.assertNotIn(name, response.headers, name)
        self.assertEqual(response.headers.get_list('Cross-Origin-Opener-Policy'),
                         ['same-origin'])
        # The app's own policy stays: browsers apply both, which only narrows.
        self.assertIn("img-src 'self'", response.headers.get_list('Content-Security-Policy'))
        self.assertEqual(response.headers.get_list('Set-Cookie'), ['app_c=3; Path=/'])

    def test_an_app_redirects_its_scripts_only_inside_its_address(self):
        fetch = {'Sec-Fetch-Mode': 'cors', 'Sec-Fetch-Dest': 'empty'}
        page = {'Sec-Fetch-Mode': 'navigate', 'Sec-Fetch-Dest': 'document'}
        host = f'127.0.0.1:{self.get_http_port()}'
        for to in ('/api/statuses', f'http://{host}/pipelines', '//127.0.0.1/api/x',
                   '/apps/sales_app/../../api/statuses', '/apps/sales_app/%2e%2e/x',
                   '/apps/board_app/', '/apps/sales_appx/'):
            with self.subTest(to=to):
                # A script's fetch would follow it with the reader's session.
                refused = self.call(f'/apps/sales_app/away?to={quote(to)}', self.viewer,
                                    headers=fetch)
                self.assertEqual(refused.code, 502)
                self.assertIn(b'redirected outside its address', refused.body)
                self.assertNotIn('Location', refused.headers)
                # Without the browser's word that it opens a page: refused too.
                self.assertEqual(self.call(f'/apps/sales_app/away?to={quote(to)}',
                                           self.viewer).code, 502)
        # A page the browser opens leaves the app for MageML's pages, its script gone.
        moved = self.call('/apps/sales_app/away?to=/pipelines', self.viewer, headers=page)
        self.assertEqual((moved.code, moved.headers['Location']), (302, '/pipelines'))
        # A form's POST kept as a POST (307) to the API: refused even for a page.
        posted = self.call('/apps/sales_app/away?to=/api/pipelines&code=307', self.viewer,
                           headers=page, method='POST', body='{}')
        self.assertEqual(posted.code, 502)
        # Inside the app, and to other sites: as before.
        for to in ('/apps/sales_app/next', 'https://elsewhere.example/x'):
            with self.subTest(to=to):
                moved = self.call(f'/apps/sales_app/away?to={quote(to)}', self.viewer,
                                  headers=fetch)
                self.assertEqual((moved.code, moved.headers['Location']), (302, to))

    def test_the_allowed_origins_of_app_yaml_reach_the_policy(self):
        folder = Path(self.repo_path, data_apps.APPS_FOLDER, 'sales_app')
        (folder / 'app.yaml').write_text(yaml.safe_dump(dict(
            framework='streamlit',
            allow=['https://api.mapbox.com', 'wss://feed.example', 'http://127.0.0.1:1'])))
        policy = self.call('/apps/sales_app/', self.viewer).headers['Content-Security-Policy']
        directives = dict(d.split(' ', 1) for d in policy.split('; '))
        self.assertIn('https://api.mapbox.com', directives['connect-src'].split())
        self.assertIn('wss://feed.example', directives['connect-src'].split())
        self.assertIn('https://api.mapbox.com', directives['frame-src'].split())
        self.assertNotIn('wss://feed.example', directives['frame-src'])
        # MageML's own host would open every path again: left out.
        self.assertNotIn('http://127.0.0.1:1', policy.replace(';', '').split())

    def test_an_app_that_fails_to_start_shows_its_output(self):
        response = self.call('/apps/broken_app/', self.viewer)
        self.assertEqual(response.code, 502)
        self.assertIn(b'no module named sales', response.body)
        self.assertEqual(data_apps.manager.status(self.repo_path, 'broken_app')['state'],
                         'stopped')
        with mock.patch('mage_ai.apps.data_apps.installed', lambda framework: False):
            missing = self.call('/apps/shiny_app/', self.viewer)
        self.assertEqual(missing.code, 502)
        self.assertIn(b'mage-ml[apps]', missing.body)
        with mock.patch('subprocess.Popen', side_effect=OSError('too many open files')):
            failed = self.call('/apps/shiny_app/', self.viewer)
        self.assertEqual(failed.code, 502)
        self.assertIn(b'OSError: too many open files', failed.body)

    async def socket(self, user, origin=None, path='/apps/sales_app/socket'):
        port = self.get_http_port()
        headers = {'Cookie': self.cookie(user),
                   'Origin': origin or f'http://127.0.0.1:{port}'}
        return await websocket_connect(
            HTTPRequest(f'ws://127.0.0.1:{port}{path}', headers=headers),
            subprotocols=['streamlit', 'token-abc'],
        )

    @gen_test(timeout=30)
    async def test_websockets_are_proxied_both_ways(self):
        connection: WebSocketClientConnection = await self.socket(self.viewer)
        opened = json.loads(await connection.read_message())
        self.assertEqual(opened['opened'], '/apps/sales_app/socket')
        self.assertEqual(opened['protocol'], 'streamlit')
        self.assertIsNone(opened['cookie'])
        self.assertEqual(connection.selected_subprotocol, 'streamlit')
        await connection.write_message('hello')
        self.assertEqual(await connection.read_message(), 'hello')
        await connection.write_message(b'\x00\x01binary', binary=True)
        self.assertEqual(await connection.read_message(), b'\x00\x01binary')
        running = data_apps.manager.get(self.repo_path, 'sales_app')
        self.assertEqual(running.sessions, 1)
        connection.close()
        for _ in range(50):
            if running.sessions == 0:
                break
            await __import__('asyncio').sleep(0.05)
        self.assertEqual(running.sessions, 0)

    @gen_test(timeout=30)
    async def test_a_websocket_from_another_site_is_refused(self):
        with self.assertRaises(Exception) as refused:
            await self.socket(self.viewer, origin='https://elsewhere.example')
        self.assertIn('403', str(refused.exception))


    @gen_test(timeout=30)
    async def test_a_websocket_from_an_origin_of_mage_allowed_origins_opens(self):
        """
        Tornado lets an Origin that matches the Host through by itself; check_origin decides
        the others, such as a UI behind a proxy listed in MAGE_ALLOWED_ORIGINS. A check that
        refused every origin passed the tests, whose origins were the server's own or another
        site's (mutation testing, Linux campaign).
        """
        listed = 'https://mage.example.com'
        with mock.patch.dict('os.environ', {'MAGE_ALLOWED_ORIGINS': listed}):
            connection = await self.socket(self.viewer, origin=listed)
            opened = json.loads(await connection.read_message())
            self.assertEqual(opened['opened'], '/apps/sales_app/socket')
            connection.close()
        with self.assertRaises(Exception) as refused:
            await self.socket(self.viewer, origin=listed)
        self.assertIn('403', str(refused.exception))

class AppManagerTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.manager = data_apps.AppManager()
        self.addCleanup(self.manager.stop_all)
        self.addCleanup(shutil.rmtree, Path(self.repo_path, data_apps.APPS_FOLDER), True)
        self.addCleanup(shutil.rmtree, Path(self.repo_path, data_apps.STATE_DIR), True)
        for patcher in (mock.patch('mage_ai.apps.data_apps.command', fake_command),
                        mock.patch('mage_ai.apps.data_apps.installed', lambda f: True)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def app(self, name, **settings):
        folder = Path(self.repo_path, data_apps.APPS_FOLDER, name)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'app.yaml').write_text(yaml.safe_dump(dict(framework='streamlit',
                                                             **settings)))
        (folder / 'app.py').write_text('\n')
        return data_apps.load(self.repo_path, name)

    def start(self, app, **kwargs):
        import asyncio

        return asyncio.run(self.manager.ensure(self.repo_path, app, **kwargs))

    @staticmethod
    def gone(pid, seconds=10) -> bool:
        deadline = time.time() + seconds
        while time.time() < deadline:
            try:
                os.killpg(pid, 0)
            except ProcessLookupError:
                return True
            except PermissionError:
                # The group's leader exited and is not reaped yet.
                pass
            time.sleep(0.05)
        return False

    def test_settings_are_checked(self):
        found = self.app('ok_app')
        self.assertEqual((found['source'], found['role'], found['idle_minutes']),
                         ('app.py', 'viewer', data_apps.IDLE_MINUTES))
        for settings, message in ((dict(framework='flask'), 'framework is streamlit'),
                                  (dict(role='owner'), 'role is one of'),
                                  (dict(idle_minutes=0), 'idle_minutes'),
                                  (dict(idle_minutes='soon'), 'idle_minutes'),
                                  (dict(datasets='sales'), 'datasets is a list'),
                                  (dict(source='../x.py'), 'not in its folder'),
                                  (dict(allow='https://a.example'), 'allow is a list'),
                                  (dict(allow=["'self'"]), 'not an origin'),
                                  (dict(allow=['https://*']), 'not an origin'),
                                  (dict(allow=['https://a.example/api']), 'not an origin'),
                                  (dict(allow=['https://a.example; script-src *']),
                                   'not an origin')):
            with self.subTest(settings=settings):
                folder = Path(self.repo_path, data_apps.APPS_FOLDER, 'bad_app')
                folder.mkdir(parents=True, exist_ok=True)
                (folder / 'app.yaml').write_text(yaml.safe_dump(
                    dict(dict(framework='dash'), **settings)))
                (folder / 'app.py').write_text('\n')
                with self.assertRaisesRegex(data_apps.AppError, message):
                    data_apps.load(self.repo_path, 'bad_app')
        listed = {a['name']: a for a in data_apps.listed(self.repo_path)}
        self.assertIn('error', listed['bad_app'])
        self.assertNotIn('error', listed['ok_app'])

    def test_an_idle_app_stops_with_its_processes(self):
        app = self.app('idle_app', idle_minutes=1)
        running = self.start(app)
        pid = running.process.pid
        self.assertEqual(self.manager.stop_idle(now=time.time() + 30), [])
        self.assertEqual(self.manager.stop_idle(now=time.time() + 61), ['idle_app'])
        # Stopped on a thread of its own, the event loop not waiting: gone shortly.
        self.assertTrue(self.gone(pid))
        # In use, it stays.
        running = self.start(app)
        running.sessions = 1
        self.assertEqual(self.manager.stop_idle(now=time.time() + 3600), [])

    def test_at_most_max_running_the_least_recently_used_idle_one_stops(self):
        with mock.patch.object(data_apps, 'MAX_RUNNING', 2):
            first = self.start(self.app('first_app'))
            second = self.start(self.app('second_app'))
            first.last_used, second.last_used = 100, 200
            self.start(self.app('third_app'))
            self.assertEqual(self.manager.status(self.repo_path, 'first_app')['state'],
                             'stopped')
            self.assertEqual(self.manager.status(self.repo_path, 'second_app')['state'],
                             'running')
            for found in self.manager.running.values():
                found.sessions = 1
            with self.assertRaises(data_apps.AppBusy):
                self.start(self.app('fourth_app'))

    def test_an_app_that_died_starts_again(self):
        app = self.app('dying_app')
        running = self.start(app)
        os.killpg(running.process.pid, signal.SIGKILL)
        running.process.wait()
        self.assertEqual(self.manager.status(self.repo_path, 'dying_app')['state'], 'stopped')
        again = self.start(app)
        self.assertNotEqual(again.process.pid, running.process.pid)
        self.assertTrue(again.alive)

    def test_newer_data_restarts_an_app_on_a_fresh_page_with_no_session(self):
        app = self.app('data_app', datasets=['daily_sales'])
        markers = iter([(1,), (1,), (2,), (2,), (3,)])
        with mock.patch.object(data_apps, 'data_marker', lambda *a: next(markers)):
            first = self.start(app)                           # started with (1,)
            same = self.start(app, fresh_page=True)           # (1,): kept
            self.assertIs(same, first)
            newer = self.start(app, fresh_page=True)          # (2,): started again
            self.assertIsNot(newer, first)
            newer.sessions = 1
            kept = self.start(app, fresh_page=True)           # someone is using it
            self.assertIs(kept, newer)

    def test_the_log_is_kept_and_its_tail_read(self):
        app = self.app('broken_app')
        with self.assertRaisesRegex(data_apps.AppError, 'stopped as it started'):
            self.start(app)
        self.assertIn('no module named sales', data_apps.log_tail(self.repo_path, 'broken_app'))

    def test_apps_a_killed_server_left_running_are_stopped_at_the_next_start(self):
        running = self.start(self.app('left_app'))
        pid = running.process.pid
        pid_file = Path(self.repo_path, data_apps.STATE_DIR, 'left_app', 'app.pid')
        self.assertEqual(pid_file.read_text(), str(pid))
        # The server died: nothing stopped the app.
        self.manager.running.clear()
        os.kill(pid, 0)
        # A pid file whose process is gone, and one whose pid another program has now.
        for name, other_pid in (('gone_app', 999_999), ('reused_app', os.getpid())):
            other = Path(self.repo_path, data_apps.STATE_DIR, name)
            other.mkdir(parents=True, exist_ok=True)
            (other / 'app.pid').write_text(str(other_pid))

        self.assertEqual(data_apps.stop_leftovers(self.repo_path), ['left_app'])
        running.process.wait(timeout=10)
        with self.assertRaises(ProcessLookupError):
            os.killpg(pid, 0)
        self.assertEqual(list(Path(self.repo_path, data_apps.STATE_DIR).glob('*/app.pid')), [])
        os.kill(os.getpid(), 0)


class AppCommandTest(DBTestCase):
    def test_each_framework_is_told_its_base_path(self):
        app = dict(name='sales_app', source='app.py')
        streamlit, _ = data_apps.command(dict(app, framework='streamlit'), 8501,
                                         '/mage/apps/sales_app')
        self.assertIn('mage/apps/sales_app', streamlit)
        self.assertEqual(streamlit[streamlit.index('--server.address') + 1], '127.0.0.1')
        dash, extra = data_apps.command(dict(app, framework='dash'), 8050,
                                        '/mage/apps/sales_app')
        self.assertEqual(extra, dict(DASH_URL_BASE_PATHNAME='/mage/apps/sales_app/'))
        self.assertIn('mage_ai.apps.launch_dash', dash)
        shiny, _ = data_apps.command(dict(app, framework='shiny'), 8000, '/apps/sales_app')
        # The launcher binds Shiny to 127.0.0.1 (launch_shiny.py).
        self.assertEqual(shiny[1:4], ['-m', 'mage_ai.apps.launch_shiny', 'app.py'])
        with mock.patch('mage_ai.settings.REQUESTS_BASE_PATH', 'mage'):
            self.assertEqual(data_apps.public_base('sales_app'), '/mage/apps/sales_app')
        with mock.patch('mage_ai.settings.REQUESTS_BASE_PATH', None):
            self.assertEqual(data_apps.public_base('sales_app'), '/apps/sales_app')

    def test_the_session_cookie_is_taken_out(self):
        self.assertEqual(without_session_cookie('a=1; oauth_token=secret; b=2'), 'a=1; b=2')
        self.assertEqual(without_session_cookie('oauth_token=secret'), '')
        self.assertEqual(without_session_cookie(''), '')
        self.assertEqual(without_session_cookie('oauth_token_x=1'), 'oauth_token_x=1')


class AppsCliTest(DBTestCase):
    def setUp(self):
        super().setUp()
        import tempfile

        from mage_ai.data_preparation.repo_manager import init_repo

        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.project = os.path.join(self.folder, 'shop')
        init_repo(self.project)

    def mage(self, *args):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        return CliRunner().invoke(app, list(args))

    def test_list_and_run(self):
        self.assertIn('No apps', self.mage('apps', self.project).output)
        for name, framework in (('sales_app', 'streamlit'), ('stock_app', 'dash')):
            folder = Path(self.project, data_apps.APPS_FOLDER, name)
            folder.mkdir(parents=True)
            (folder / 'app.yaml').write_text(f'framework: {framework}\n')
            (folder / 'app.py').write_text('\n')
        broken = Path(self.project, data_apps.APPS_FOLDER, 'broken_app')
        broken.mkdir()
        (broken / 'app.yaml').write_text('framework: flask\n')

        with mock.patch('mage_ai.apps.data_apps.installed',
                        lambda framework: framework == 'streamlit'):
            listed = self.mage('apps', self.project)
            self.assertEqual(listed.exit_code, 0, listed.output)
            self.assertIn('sales_app  streamlit  viewer and up\n', listed.output)
            self.assertIn('stock_app  dash  viewer and up  (not installed: dash)', listed.output)
            self.assertIn('framework is streamlit, dash or shiny', listed.output)

            missing = self.mage('apps', self.project, 'stock_app')
            self.assertEqual(missing.exit_code, 1)
            self.assertIn('mage-ml[apps]', missing.output)
            with mock.patch('subprocess.call', return_value=0) as call:
                ran = self.mage('apps', self.project, 'sales_app', '--port', '8701')
            self.assertEqual(ran.exit_code, 0, ran.output)
            self.assertIn('http://127.0.0.1:8701/', ran.output)
            args = call.call_args.args[0]
            self.assertIn('8701', args)
            # The project is its real folder (L-048; on macOS /var is /private/var).
            project = os.path.realpath(self.project)
            self.assertEqual(call.call_args.kwargs['cwd'],
                             os.path.join(project, 'apps', 'sales_app'))
            self.assertEqual(call.call_args.kwargs['env']['MAGE_REPO_PATH'], project)
        self.assertEqual(self.mage('apps', self.project, 'nope').exit_code, 1)
