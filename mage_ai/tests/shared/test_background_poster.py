"""The background poster lineage events and trace spans go through."""
import threading
from unittest.mock import patch

from mage_ai.shared.background_poster import BackgroundPoster, PerProcess
from mage_ai.tests.base_test import TestCase


class Recorder(BackgroundPoster):
    batch_size = 3
    batch_wait = 0.2
    queue_size = 4

    def __init__(self, settings):
        self.batches = []
        self.fail = False
        self.gate = threading.Event()
        self.gate.set()
        super().__init__(settings)

    def post(self, batch):
        self.gate.wait()
        if self.fail:
            raise OSError('backend down')
        self.batches.append(list(batch))

    def failure(self, batch, error):
        return f'{len(batch)} not sent: {error}'


class BackgroundPosterTest(TestCase):
    def test_items_are_posted_in_batches_and_flush_waits_for_them(self):
        poster = Recorder({})
        for n in range(4):
            poster.emit({'n': n})
        poster.flush(5)
        self.assertEqual([item['n'] for batch in poster.batches for item in batch], [0, 1, 2, 3])
        self.assertTrue(all(len(batch) <= 3 for batch in poster.batches))
        self.assertEqual((poster.sent, poster.failed, poster.dropped), (4, 0, 0))

    def test_a_full_queue_drops_and_counts(self):
        poster = Recorder({})
        poster.gate.clear()
        for n in range(20):
            poster.emit({'n': n})
        self.assertGreater(poster.dropped, 0)
        poster.gate.set()
        poster.flush(5)
        self.assertEqual(poster.sent + poster.dropped, 20)

    def test_failures_are_counted_and_reported_once_a_minute(self):
        poster = Recorder({})
        poster.fail = True
        with patch('builtins.print') as printed:
            for n in range(3):
                poster.emit({'n': n})
                poster.flush(5)
        self.assertEqual(poster.failed, 3)
        self.assertEqual(printed.call_count, 1)
        self.assertIn('not sent: backend down', printed.call_args[0][0])


class PerProcessTest(TestCase):
    def test_one_poster_per_settings_and_process(self):
        posters = PerProcess(Recorder, 1)
        self.assertIsNone(posters.get(None))
        first = posters.get({'url': 'a'})
        self.assertIs(posters.get({'url': 'a'}), first)
        second = posters.get({'url': 'b'})
        self.assertIsNot(second, first)
        # A forked child gets its own: the parent's thread does not run there.
        second.pid = -1
        self.assertIsNot(posters.get({'url': 'b'}), second)
