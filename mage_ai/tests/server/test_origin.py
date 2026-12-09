import os
import unittest
from unittest.mock import patch

from mage_ai.server.origin import origin_allowed, refusal_message


class OriginTest(unittest.TestCase):
    def test_the_same_host_and_port_is_allowed(self):
        self.assertTrue(origin_allowed('http://localhost:6789', 'localhost:6789'))
        self.assertTrue(origin_allowed('https://mage.example.com', 'mage.example.com:443'))

    def test_another_port_or_host_is_refused(self):
        self.assertFalse(origin_allowed('http://localhost:3000', 'localhost:6789'))
        self.assertFalse(origin_allowed('https://wiki.example.com', 'mage.example.com'))
        self.assertFalse(origin_allowed('http://127.0.0.1:6789', 'localhost:6789'))

    def test_a_host_without_a_port_matches_by_name(self):
        # nginx's `proxy_set_header Host $host` drops the port.
        self.assertTrue(origin_allowed('https://mage.example.com:8443', 'mage.example.com'))

    def test_no_origin_is_not_a_page_and_null_is_refused(self):
        self.assertTrue(origin_allowed(None, 'localhost:6789'))
        self.assertFalse(origin_allowed('null', 'localhost:6789'))
        self.assertFalse(origin_allowed('http://[bad', 'localhost:6789'))

    def test_listed_origins_are_allowed(self):
        with patch.dict(os.environ, MAGE_ALLOWED_ORIGINS=' https://mage.example.com/ ,'):
            self.assertTrue(origin_allowed('https://mage.example.com', '127.0.0.1:6789'))
            self.assertFalse(origin_allowed('https://other.example.com', '127.0.0.1:6789'))

    def test_a_refusal_names_the_page_and_the_setting(self):
        message = refusal_message('http://localhost:3000')
        self.assertIn('http://localhost:3000', message)
        self.assertIn('MAGE_ALLOWED_ORIGINS', message)
