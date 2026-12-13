"""
With authentication on: a session cookie that does not decode (another JWT_SECRET, a cut
value, an old format) is an invalid token, answered 401 so the frontend signs in again, not
an exception that answers 500 to every request; and the traceback of a failure goes to a
signed-in user only, the server's log otherwise.
"""
import json
from unittest.mock import patch

from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.api.middleware import OAuthMiddleware
from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.models.oauth import Oauth2Application
from mage_ai.server.api.base import BaseHandler
from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID
from mage_ai.tests.base_test import DBTestCase


class Echo(OAuthMiddleware):
    def get(self):
        error = self.request.error
        self.write(dict(error=error and error['type'], user=bool(self.request.current_user)))

    def post(self):
        self.get()


class MiddlewareTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        if not Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID):
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        db_connection.session.commit()
        patcher = patch('mage_ai.api.middleware.REQUIRE_USER_AUTHENTICATION', True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def get_app(self):
        return Application([(r'/echo', Echo), (r'/api/sessions', Echo)])

    def test_signing_in_with_another_servers_token_is_not_refused(self):
        # The browser kept the token of a server that ran on the same address before; the
        # sign-in answered 401 "Invalid OAuth token" until the cookie was cleared.
        for headers in (
            {'Cookie': 'oauth_token=eyJhbGciOiJIUzI1NiJ9.e30.bad'},
            {'OAUTH-TOKEN': 'not-a-token-this-server-made'},
        ):
            with self.subTest(headers=headers):
                headers = {'X-API-KEY': OAUTH2_APPLICATION_CLIENT_ID, **headers}
                signing_in = self.fetch('/api/sessions', method='POST', body='{}',
                                        headers=headers)
                self.assertEqual(json.loads(signing_in.body),
                                 dict(error=None, user=False))
                anything_else = self.fetch('/echo', headers=headers)
                self.assertEqual(anything_else.code, 401, anything_else.body)

    def test_a_cookie_that_does_not_decode_is_an_invalid_token(self):
        for cookie in ('oauth_token=not-a-jwt', 'oauth_token=eyJhbGciOiJIUzI1NiJ9.e30.bad'):
            with self.subTest(cookie=cookie):
                response = self.fetch('/echo', headers={
                    'X-API-KEY': OAUTH2_APPLICATION_CLIENT_ID, 'Cookie': cookie,
                })
                self.assertEqual(response.code, 401, response.body)
                self.assertIn(b'invalid_oauth_token', response.body)


    def test_a_body_that_is_json_but_not_an_object_has_no_api_key(self):
        # The key is read from a POST body when the header is missing; a list or a string
        # body raised AttributeError and every such request answered 500, where a missing key
        # answers 401.
        for body in ('[]', '"text"', '5', 'null'):
            with self.subTest(body=body):
                response = self.fetch('/echo', method='POST', body=body)
                self.assertEqual(response.code, 401, response.body)
                self.assertEqual(json.loads(response.body)['error'], 'invalid_api_key')

class Fails(BaseHandler):
    def prepare(self):
        signed_in = self.get_argument('signed_in', None)
        self.request.current_user = object() if signed_in else None

    def get(self):
        raise RuntimeError('the source failed')


class ErrorAnswerTest(AsyncHTTPTestCase):
    def get_app(self):
        return Application([(r'/fails', Fails)])

    def test_only_a_signed_in_user_gets_the_traceback(self):
        with patch('mage_ai.server.api.base.REQUIRE_USER_AUTHENTICATION', True), \
                self.assertLogs('mage_ai.server.api.base', level='ERROR') as logged:
            stranger = json.loads(self.fetch('/fails').body)['error']
        # The exception's message, which callers with a trigger token need; no traceback,
        # whose frames name the server's files.
        self.assertEqual(stranger['exception'], 'the source failed')
        self.assertNotIn('Traceback', json.dumps(stranger))
        self.assertNotIn(__file__, json.dumps(stranger))
        self.assertIn(__file__, '\n'.join(logged.output))

        with patch('mage_ai.server.api.base.REQUIRE_USER_AUTHENTICATION', True):
            editor = json.loads(self.fetch('/fails?signed_in=1').body)['error']
        self.assertIn('Traceback', editor['message'])
        self.assertIn(__file__, editor['message'])


class CrossOriginWriteTest(AsyncHTTPTestCase, DBTestCase):
    """
    SameSite=Strict sends the cookie with requests from other ports and subdomains of the
    same site; a "simple" text/plain POST from such a page needs no preflight. A write the
    cookie signs must come from the server's own pages.
    """

    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        from mage_ai.authentication.oauth2 import encode_token, generate_access_token
        from mage_ai.tests.factory import create_user

        client = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID) or \
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        token = generate_access_token(create_user(), application=client)
        db_connection.session.commit()
        self.cookie = f'oauth_token={encode_token(token.token, token.expires)}'
        self.token = token.token
        patcher = patch('mage_ai.api.middleware.REQUIRE_USER_AUTHENTICATION', True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def get_app(self):
        return Application([(r'/echo', Echo)])

    def post(self, origin=None, **headers):
        body = json.dumps(dict(api_key=OAUTH2_APPLICATION_CLIENT_ID))
        if origin:
            headers['Origin'] = origin
        return self.fetch('/echo', method='POST', body=body,
                          headers={'Content-Type': 'text/plain', **headers})

    def test_a_page_on_another_port_cannot_write_with_the_cookie(self):
        response = self.post('http://127.0.0.1:3000', Cookie=self.cookie)
        self.assertEqual(response.code, 403, response.body)
        self.assertEqual(json.loads(response.body), dict(error='cross_origin', user=False))

    def test_the_servers_own_pages_write_with_the_cookie(self):
        own = f'http://127.0.0.1:{self.get_http_port()}'
        for origin in (own, None):
            with self.subTest(origin=origin):
                response = self.post(origin, Cookie=self.cookie)
                self.assertEqual(json.loads(response.body), dict(error=None, user=True))

    def test_a_listed_origin_writes_with_the_cookie(self):
        with patch.dict('os.environ', MAGE_ALLOWED_ORIGINS='https://mage.example.com/'):
            response = self.post('https://MAGE.example.com', Cookie=self.cookie)
        self.assertEqual(json.loads(response.body), dict(error=None, user=True))

    def test_a_token_in_a_header_is_not_ambient(self):
        response = self.post('http://127.0.0.1:3000', Authorization=f'Bearer {self.token}')
        self.assertEqual(json.loads(response.body), dict(error=None, user=True))

    def test_a_read_from_another_page_is_not_refused(self):
        response = self.fetch('/echo', headers={
            'X-API-KEY': OAUTH2_APPLICATION_CLIENT_ID, 'Cookie': self.cookie,
            'Origin': 'http://127.0.0.1:3000',
        })
        self.assertEqual(json.loads(response.body), dict(error=None, user=True))
