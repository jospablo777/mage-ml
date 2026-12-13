"""
The server's own handlers answer odd input as refusals. tools/handler_fuzz.py found the event
and event matcher handlers answering 500 with the traceback for a body that is not JSON or not
an object, a matcher id that is not a number, and a matcher that does not exist (Linux
campaign).
"""
import json
from unittest.mock import patch

from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleType
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.server.api.blocks import ApiPipelineBlockAnalysisHandler
from mage_ai.server.api.events import (
    ApiEventHandler,
    ApiEventMatcherDetailHandler,
    ApiEventMatcherListHandler,
)
from mage_ai.server.api.runs import ApiRunHandler
from mage_ai.tests.base_test import DBTestCase


class LegacyHandlerInputTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        # Sign-in off: the handlers' own answers, not the middleware's 401.
        for name in ('mage_ai.settings.REQUIRE_USER_AUTHENTICATION',
                     'mage_ai.api.middleware.REQUIRE_USER_AUTHENTICATION',
                     'mage_ai.server.api.base.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(name, False)
            patcher.start()
            self.addCleanup(patcher.stop)

    def get_app(self):
        return Application([
            (r'/api/events', ApiEventHandler),
            (r'/api/event_matchers', ApiEventMatcherListHandler),
            (r'/api/event_matchers/(?P<event_matcher_id>\w+)', ApiEventMatcherDetailHandler),
            (r'/api/runs/(?P<token>\w+)', ApiRunHandler),
            (r'/api/pipelines/(?P<pipeline_uuid>\w+)/blocks/(?P<block_uuid>[\w\-\%2f\.]+)'
             r'/analyses', ApiPipelineBlockAnalysisHandler),
        ])

    def error(self, path, method='GET', body=None):
        response = self.fetch(path, method=method, body=body,
                              allow_nonstandard_methods=True)
        return (json.loads(response.body).get('error') or {})

    def test_a_body_that_is_not_a_json_object_is_a_400(self):
        with patch('mage_ai.server.api.events.EventTrigger'):
            odd = ('{', '[]', '"text"', 'null', b'\xff')
            for path, bodies in (
                ('/api/events', odd),
                ('/api/event_matchers', odd + (
                    '{"event_matcher": [1]}', '{"event_matchers": [1]}',
                    '{"event_matchers": "text"}',
                )),
            ):
                for body in bodies:
                    with self.subTest(path=path, body=body):
                        error = self.error(path, 'POST', body)
                        self.assertEqual(error.get('code'), 400, error)
                        self.assertNotIn('Traceback', json.dumps(error))

    def test_a_matcher_that_is_not_there_is_a_404(self):
        for path, method, body in (
            ('/api/event_matchers/no_such', 'GET', None),
            ('/api/event_matchers/987654', 'GET', None),
            ('/api/event_matchers/987654', 'PUT', '{"event_matcher": {}}'),
            ('/api/event_matchers/987654', 'DELETE', None),
        ):
            with self.subTest(path=path, method=method):
                self.assertEqual(self.error(path, method, body).get('code'), 404)

    def test_a_run_that_is_not_an_object_is_a_400(self):
        PipelineSchedule.create(
            name='legacy_input', pipeline_uuid='legacy_input', schedule_type=ScheduleType.API,
            token='legacyinputtoken',
        )
        for body in ('[]', '{"run": [1]}', '{"run": "text"}', '{"run": {"variables": [1]}}'):
            with self.subTest(body=body):
                error = self.error('/api/runs/legacyinputtoken', 'POST', body)
                self.assertEqual(error.get('code'), 400, error)

    def test_analyses_of_a_pipeline_or_block_that_is_not_there_are_a_404(self):
        Pipeline.create('legacy_analyses', repo_path=self.repo_path)
        for path in (
            '/api/pipelines/no_such_pipeline/blocks/load/analyses',
            '/api/pipelines/legacy_analyses/blocks/no_such_block/analyses',
        ):
            with self.subTest(path=path):
                error = self.error(path)
                self.assertEqual(error.get('code'), 404, error)
                self.assertNotIn('Traceback', json.dumps(error))
