"""
API answers that refuse a request (4xx) are logged as one warning; the server's own errors
(5xx) as errors. Every 404 and 403 was two ERROR lines, which buried the real ones.
"""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.api import logging as api_logging
from mage_ai.api import views


class ApiErrorLoggingTest(unittest.TestCase):
    def log(self, err):
        request = SimpleNamespace(current_user=SimpleNamespace(id=7), oauth_token=None,
                                  method='GET')
        with patch.dict('os.environ', {'DISABLE_API_TERMINAL_OUTPUT': ''}), \
                self.assertLogs(api_logging.LOGGER, level='DEBUG') as logs:
            getattr(views, '__log_error')(request, err, resource='pipelines', pk='p',
                                           user_id=7)
        return [(r.levelname, r.getMessage()) for r in logs.records if r.levelname != 'DEBUG']

    def test_a_refusal_is_one_warning(self):
        records = self.log(dict(code=404, message='Unknown pipeline.', type='record_not_found'))
        self.assertEqual(len(records), 1, records)
        level, message = records[0]
        self.assertEqual(level, 'WARNING')
        self.assertIn('[REFUSED] GET /pipelines/p [user: 7]', message)

    def test_a_server_error_is_an_error(self):
        records = self.log(dict(code=500, message='boom', type='server_error'))
        self.assertEqual([level for level, _ in records], ['ERROR', 'ERROR'])
        self.assertIn('[ERROR] GET /pipelines/p', records[-1][1])
        records = self.log(ValueError('not a dict'))
        self.assertIn('ERROR', [level for level, _ in records])
