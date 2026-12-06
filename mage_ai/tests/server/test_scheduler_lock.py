"""
Two schedulers on one project without Redis each ran the other's running block again, every
tick, and it never finished (I-889). A second scheduler waits for the first to stop.
"""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from mage_ai.server.scheduler_manager import hold_scheduler_lock

SECOND = '''
import sys
from mage_ai.server.scheduler_manager import hold_scheduler_lock
hold_scheduler_lock(sys.argv[1])
print('scheduling', flush=True)
'''


class SchedulerLockTest(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), 'project', '.scheduler.lock')

    @patch('mage_ai.settings.server.REDIS_URL', None)
    def test_a_second_scheduler_waits_until_the_first_stops(self):
        first = hold_scheduler_lock(self.path)
        self.assertIsNotNone(first)
        env = dict(os.environ, REDIS_URL='')
        second = subprocess.Popen([sys.executable, '-c', SECOND, self.path],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, env=env)
        try:
            time.sleep(3)
            # Still waiting: it schedules nothing while the first runs.
            self.assertIsNone(second.poll())
            first.close()
            out, err = second.communicate(timeout=30)
            self.assertIn('scheduling', out)
            self.assertIn('Another MageML scheduler runs on this project', err)
            with open(self.path, encoding='utf-8') as file:
                self.assertIn(f'pid {second.pid}', file.read())
        finally:
            if second.poll() is None:
                second.kill()

    @patch('mage_ai.settings.server.REDIS_URL', 'redis://example:6379')
    def test_with_redis_schedulers_coordinate_there(self):
        self.assertIsNone(hold_scheduler_lock(self.path))
        self.assertFalse(os.path.exists(self.path))
