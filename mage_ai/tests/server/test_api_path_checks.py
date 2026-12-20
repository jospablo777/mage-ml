"""
BaseApiHandler, in front of every API resource request, refuses a path or a query value with
../ in it (file_contents takes a file's path as its id). No test reached the check: a check
that refused every query value, or none, passed them (mutation testing, Linux campaign).
"""
from unittest.mock import patch

from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.server.api.v1 import ApiResourceDetailHandler, ApiResourceListHandler
from mage_ai.tests.base_test import DBTestCase


class ApiPathChecksTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        for target in ('mage_ai.settings.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.middleware.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, False)
            patcher.start()
            self.addCleanup(patcher.stop)

    def get_app(self):
        # As in server.py.
        return Application([
            (r'/api/(?P<resource>file_contents)/(?P<pk>.+)', ApiResourceDetailHandler),
            (r'/api/(?P<resource>\w+)', ApiResourceListHandler),
            (r'/api/(?P<resource>\w+)/(?P<pk>.+)', ApiResourceDetailHandler),
        ])

    def test_a_path_or_query_value_that_climbs_out_is_refused(self):
        for path in ('/api/file_contents/..%2F..%2F..%2Fetc%2Fpasswd',
                     # Encoded twice: the resources decode their ids again (L-289).
                     '/api/file_contents/..%252F..%252F..%252Fetc%252Fpasswd',
                     '/api/pipeline_interactions/..%252F..%252Foutside',
                     '/api/pipelines?name=..%25252F..%25252Fetc',
                     '/api/pipelines?name=..%2F..%2Fetc%2Fpasswd',
                     '/api/pipelines?name=..%5C..%5Cwindows'):
            with self.subTest(path=path):
                response = self.fetch(path)
                self.assertEqual(response.code, 400, response.body)
                self.assertIn(b'path traversal', response.body)

    def test_a_plain_query_value_passes(self):
        response = self.fetch('/api/pipelines?name=orders')
        self.assertEqual(response.code, 200, response.body)
        self.assertNotIn(b'path traversal', response.body)
