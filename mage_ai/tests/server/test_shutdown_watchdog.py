import os
import unittest
from unittest import mock

from mage_ai.server import shutdown_watchdog


class TimeoutSecondsTest(unittest.TestCase):
    def test_the_setting_and_its_fallbacks(self):
        for value, seconds in (
            (None, 30.0),
            ('', 30.0),
            ('abc', 30.0),
            ('inf', 30.0),
            ('nan', 30.0),
            ('12.5', 12.5),
            ('0', 0.0),
        ):
            with self.subTest(value=value):
                env = {} if value is None else {shutdown_watchdog.TIMEOUT_ENV: value}
                with mock.patch.dict(os.environ, env, clear=False):
                    if value is None:
                        os.environ.pop(shutdown_watchdog.TIMEOUT_ENV, None)
                    self.assertEqual(shutdown_watchdog.timeout_seconds(), seconds)

    def test_zero_turns_the_watchdog_off(self):
        with mock.patch.dict(os.environ, {shutdown_watchdog.TIMEOUT_ENV: '0'}):
            self.assertIsNone(shutdown_watchdog.arm('a test'))
