"""
GET /reports/<name>/<render>: a render served to signed-in readers the report's role allows,
sandboxed so its scripts cannot act with the reader's session; a reader without the session
cookie (a link opened from an email, which a SameSite=Strict cookie leaves out) is reloaded
once from this origin and then sent to sign in, and back.
"""
import json
import shutil
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import yaml
from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.apps import reports
from mage_ai.authentication.oauth2 import encode_token, generate_access_token
from mage_ai.orchestration.db.models.oauth import Oauth2Application, Role
from mage_ai.server.api.reports import ReportPageHandler
from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user

ROUTE = r'/reports/(?P<name>[a-z][a-z0-9_]{0,63})/(?P<render_id>[\w\-]+)'


class ReportPagesTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        for target in ('mage_ai.server.api.reports.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = patch('mage_ai.settings.repo.get_repo_path', return_value=self.repo_path)
        patcher.start()
        self.addCleanup(patcher.stop)
        for folder in (reports.REPORTS_FOLDER, reports.RENDERS_DIR):
            self.addCleanup(shutil.rmtree, Path(self.repo_path, folder), True)
        self.renders = {}
        for name, role in (('open_report', 'viewer'), ('board_report', 'admin')):
            source = Path(self.repo_path, reports.REPORTS_FOLDER, name)
            source.mkdir(parents=True)
            (source / 'report.yaml').write_text(yaml.safe_dump(dict(role=role)))
            (source / 'report.ipynb').write_text('{}')
            render_id = '20261206T070000Z-abcd'
            folder = Path(self.repo_path, reports.RENDERS_DIR, name, render_id)
            folder.mkdir(parents=True)
            (folder / 'report.html').write_text(f'<html><body>{name} body</body></html>')
            (folder / 'render.json').write_text(json.dumps(dict(
                id=render_id, status='succeeded', started_at='2026-12-06T07:00:00+00:00')))
            self.renders[name] = render_id
        Role.create_default_roles()

    def get_app(self):
        return Application([(ROUTE, ReportPageHandler)])

    def cookie(self, user):
        client = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID) or \
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        token = generate_access_token(user, client)
        return f'oauth_token={encode_token(token.token, token.expires)}'

    def get(self, path, user=None):
        headers = {'Cookie': self.cookie(user)} if user is not None else {}
        return self.fetch(path, headers=headers, follow_redirects=False)

    def test_a_reader_with_the_role_gets_the_render_sandboxed(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        for render_id in ('latest', self.renders['open_report']):
            with self.subTest(render_id=render_id):
                response = self.get(f'/reports/open_report/{render_id}', viewer)
                self.assertEqual(response.code, 200, response.body)
                self.assertIn(b'open_report body', response.body)
                policy = response.headers['Content-Security-Policy']
                self.assertTrue(policy.startswith('sandbox '))
                self.assertNotIn('allow-same-origin', policy)
                self.assertEqual(response.headers['X-Content-Type-Options'], 'nosniff')

    def test_a_report_above_the_readers_role_is_not_found(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        admin = create_user(roles_new=[Role.get_role('Admin')])
        hidden = self.get('/reports/board_report/latest', viewer)
        missing = self.get('/reports/no_report/latest', viewer)
        self.assertEqual((hidden.code, missing.code), (404, 404))
        # Hidden and missing read alike, so the name is not confirmed.
        self.assertIn(b'with a render latest you can read', hidden.body)
        self.assertIn(b'with a render latest you can read', missing.body)
        self.assertEqual(self.get('/reports/board_report/latest', admin).code, 200)
        nobody = create_user()
        self.assertEqual(self.get('/reports/open_report/latest', nobody).code, 404)

    def test_render_ids_cannot_leave_the_renders_folder(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        for path in ('/reports/open_report/..%2F..%2Freport.yaml',
                     '/reports/open_report/20261206T070000Z-ffff',
                     '/reports/open_report/..'):
            with self.subTest(path=path):
                self.assertIn(self.get(path, viewer).code, (404,))

    def test_without_the_cookie_the_page_reloads_once_then_sends_to_sign_in(self):
        first = self.get('/reports/open_report/latest')
        self.assertEqual(first.code, 401)
        self.assertIn(b'http-equiv="refresh"', first.body)
        self.assertIn(b'/reports/open_report/latest?signed_in_checked=1', first.body)
        self.assertNotIn(b'open_report body', first.body)

        second = self.get('/reports/open_report/latest?signed_in_checked=1')
        self.assertEqual(second.code, 302)
        location = urlparse(second.headers['Location'])
        self.assertEqual(location.path, '/sign-in')
        self.assertEqual(parse_qs(location.query)['redirect_url'],
                         ['/reports/open_report/latest'])

        expired = self.fetch('/reports/open_report/latest?signed_in_checked=1',
                             headers={'Cookie': 'oauth_token=not-a-token'},
                             follow_redirects=False)
        self.assertEqual(expired.code, 302)

    def test_under_a_base_path_sign_in_keeps_it(self):
        app = Application([(ROUTE.replace('/', '/mage/', 1), ReportPageHandler)])
        self._app = app
        self.http_server.request_callback = app
        response = self.get('/mage/reports/open_report/latest?signed_in_checked=1')
        self.assertEqual(response.code, 302)
        location = urlparse(response.headers['Location'])
        self.assertEqual(location.path, '/mage/sign-in')
        self.assertEqual(parse_qs(location.query)['redirect_url'],
                         ['/mage/reports/open_report/latest'])
