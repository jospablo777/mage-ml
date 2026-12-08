from unittest.mock import patch

from mage_ai.shared.retry import retry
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
