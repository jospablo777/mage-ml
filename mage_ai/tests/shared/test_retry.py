from unittest.mock import patch

from mage_ai.shared.retry import retry, retry_wait
from mage_ai.tests.base_test import TestCase


class RetryTests(TestCase):
    def test_retry(self):
        import threading

        me = threading.get_ident()
        slept = []
        patcher = patch('time.sleep', side_effect=lambda seconds: slept.append(
            (threading.get_ident(), seconds)))
        patcher.start()
        self.addCleanup(patcher.stop)
        attempts = []

        @retry(retries=2, max_delay=40)
        def test_func():
            attempts.append(1)
            raise ValueError('error')

        with self.assertRaisesRegex(ValueError, 'error'):
            test_func()
        # Three attempts, with the delay doubling between them. The check used to sit
        # inside the assertRaises block, after the raise, so it never ran.
        self.assertEqual(len(attempts), 3)
        # time.sleep is patched for the whole process: a thread an earlier test left running
        # (sleeping 1 s in a loop) added its calls. Only this thread's count.
        self.assertEqual([delay for thread, delay in slept if thread == me], [5, 10])

    def attempts_and_waits(self, error=ValueError, **settings):
        attempts, waits = [], []
        with patch('mage_ai.shared.stopping.pause',
                   side_effect=lambda seconds: waits.append(seconds) or True):
            @retry(**settings)
            def always_fails():
                attempts.append(1)
                raise error('error')

            with self.assertRaises(error):
                always_fails()
        return len(attempts), waits

    def test_max_delay_caps_each_wait_and_every_retry_is_made(self):
        # It was the limit of the waits added up: three retries of 30 s made one (F-29).
        self.assertEqual(self.attempts_and_waits(retries=3, delay=30), (4, [30, 60, 60]))
        self.assertEqual(self.attempts_and_waits(retries=3, delay=10, max_delay=10),
                         (4, [10, 10, 10]))
        self.assertEqual(self.attempts_and_waits(retries=2, delay=90), (3, [90, 90]))
        self.assertEqual(
            self.attempts_and_waits(retries=2, delay=90, exponential_backoff=False),
            (3, [90, 90]))
        self.assertEqual(retry_wait(5000, 1, 60, True), 60)

    def test_code_that_does_not_parse_is_not_tried_again(self):
        # The same code cannot compile on the second attempt (F-15).
        self.assertEqual(self.attempts_and_waits(SyntaxError, retries=3), (1, []))
