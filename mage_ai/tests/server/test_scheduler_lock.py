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


class FullDiskTest(unittest.TestCase):
    """A full disk under MAGE_DATA_DIR (checked on a 40 MB disk image, 2026-12-07)."""

    @patch('mage_ai.settings.server.REDIS_URL', None)
    def test_the_scheduler_waits_for_space_instead_of_stopping(self):
        import builtins
        import errno

        from mage_ai.server import scheduler_manager

        path = os.path.join(tempfile.mkdtemp(), 'project', '.scheduler.lock')
        real_open = builtins.open
        tries = []

        def full_twice(file, *args, **kwargs):
            if file == path and len(tries) < 2:
                tries.append(file)
                raise OSError(errno.ENOSPC, 'No space left on device', file)
            return real_open(file, *args, **kwargs)

        with patch('builtins.open', full_twice), \
                patch.object(scheduler_manager.time, 'sleep') as sleep, \
                self.assertLogs(scheduler_manager.logger, level='ERROR') as logs:
            handle = hold_scheduler_lock(path)
        self.addCleanup(handle.close)
        self.assertEqual(len(tries), 2)
        self.assertEqual(sleep.call_count, 2)
        # Said once, not at every try.
        self.assertEqual(sum('disk is full' in line for line in logs.output), 1)

    def test_a_cache_the_disk_refuses_stays_in_memory(self):
        import errno

        from mage_ai.cache.base import BaseCache

        class Cache(BaseCache):
            cache_key = 'refused'

        cache = Cache(repo_path=tempfile.mkdtemp(), repo_config={})
        with patch.object(cache.storage.__class__, 'write_json_file',
                          side_effect=OSError(errno.ENOSPC, 'No space left on device')):
            cache.set('refused', {'kept': 1})
        self.assertEqual(cache.get('refused'), {'kept': 1})

    def test_a_start_cache_that_fails_does_not_stop_the_server(self):
        import asyncio
        import errno

        from mage_ai.server import server

        async def full():
            raise OSError(errno.ENOSPC, 'No space left on device', '/data/.cache')

        with patch.object(server, 'is_debug', return_value=False), \
                self.assertLogs(server.logger, level='ERROR') as logs:
            asyncio.run(server._initialize_cache('tag cache', full()))
        self.assertIn('the disk is full (/data/.cache)', logs.output[0])
