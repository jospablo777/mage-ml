from unittest.mock import patch

from mage_ai.retries import StopRetrying
from mage_ai.shared.retry import never_retry_match, retry, retry_wait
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

    def test_a_block_can_stop_its_retries(self):
        # A 404 was tried again with all its waits (F-47).
        self.assertEqual(self.attempts_and_waits(StopRetrying, retries=3), (1, []))

    def test_an_error_never_retry_names_is_not_tried_again(self):
        self.assertEqual(
            self.attempts_and_waits(FileNotFoundError, retries=3, never_retry=['OSError']),
            (1, []))
        self.assertEqual(
            self.attempts_and_waits(ValueError, retries=1, never_retry=['OSError']), (2, [5]))

    def test_never_retry_matches_types_and_whole_words_of_the_message(self):
        class HTTPError(OSError):
            pass

        error = HTTPError('404 Client Error: Not Found for url: https://x.org/2031.csv')
        name = f'{HTTPError.__module__}.{HTTPError.__qualname__}'
        for entry in ('404', 'HTTPError', 'OSError', name, 'not found', '404 Client Error'):
            self.assertEqual(never_retry_match(error, ['no', entry]), entry)
        for entry in ('40', '500', 'Error for', 'Exception', 'HTTPErr'):
            self.assertIsNone(never_retry_match(error, [entry]), entry)
        self.assertIsNone(never_retry_match(ValueError('row 1404 is wrong'), ['404']))

    def test_an_error_of_another_process_matches_by_its_message_and_not_its_traceback(self):
        error = RuntimeError('HTTPError: busy\n\n  File "load.py", line 404, in load')
        error.error_message = 'HTTPError: busy'
        error.error_types = ['HTTPError', 'requests.exceptions.HTTPError']
        self.assertIsNone(never_retry_match(error, ['404']))
        self.assertEqual(never_retry_match(error, ['HTTPError']), 'HTTPError')

    def test_each_retry_is_reported_with_its_seconds_and_wait(self):
        seen = []
        self.attempts_and_waits(retries=2, delay=3,
                                on_retry=lambda seconds, wait: seen.append(wait))
        self.assertEqual(seen, [3, 6])
