import signal
import threading
from unittest import TestCase

from mage_ai.tests.signal_utils import sigterm_on_sleep


class SigtermOnSleepTest(TestCase):
    """Patching time.sleep patches it for every thread: a stand-in that signalled from any
    thread ended the xdist worker when a thread an earlier test left slept (I-818)."""

    def setUp(self):
        self.received = []
        previous = signal.signal(signal.SIGTERM,
                                 lambda signum, _frame: self.received.append(signum))
        self.addCleanup(signal.signal, signal.SIGTERM, previous)

    def test_another_thread_sleeps_and_sends_nothing(self):
        sleep = sigterm_on_sleep()
        other = threading.Thread(target=sleep, args=(0.01,))
        other.start()
        other.join()

        self.assertEqual(self.received, [])

    def test_the_tests_thread_sends_sigterm(self):
        sigterm_on_sleep()(5)

        self.assertEqual(self.received, [signal.SIGTERM])
