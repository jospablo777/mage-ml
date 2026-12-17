"""The server and the scheduler give freed memory back to the system (L-212)."""
import ctypes.util
import platform
import subprocess
import sys
import textwrap
import unittest
from unittest.mock import MagicMock, patch

from mage_ai.shared import memory_release


def _glibc() -> bool:
    return sys.platform.startswith('linux') and platform.libc_ver()[0] == 'glibc'


class ReleaseTest(unittest.TestCase):
    @unittest.skipUnless(_glibc(), 'malloc_trim is glibc\'s')
    def test_freed_heap_goes_back_to_the_system(self):
        # 100 MB in small blocks (glibc's heap, not mmap), freed, with one block allocated
        # after them so the heap's top cannot shrink on its own: what a large API answer
        # leaves. The resident memory before and after release().
        code = textwrap.dedent(f'''
            import ctypes, os
            from mage_ai.shared import memory_release
            libc = ctypes.CDLL({ctypes.util.find_library('c')!r})
            libc.malloc.restype = ctypes.c_void_p
            libc.malloc.argtypes = [ctypes.c_size_t]
            libc.free.argtypes = [ctypes.c_void_p]
            page = os.sysconf('SC_PAGE_SIZE')

            def resident():
                with open('/proc/self/statm') as f:
                    return int(f.read().split()[1]) * page

            blocks = [libc.malloc(1000) for _ in range(100_000)]
            for block in blocks:
                ctypes.memset(block, 1, 1000)
            pin = libc.malloc(1000)
            for block in blocks:
                libc.free(block)
            before = resident()
            released = memory_release.release()
            print(before, resident(), released)
        ''')
        out = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                             check=True).stdout.split()
        before, after, released = int(out[0]), int(out[1]), out[2]
        self.assertEqual(released, 'True')
        self.assertLess(after, before - 50 * 2**20, f'{before} -> {after}')

    def test_nothing_to_call_still_collects(self):
        with patch.object(memory_release, '_trim_function', return_value=None), \
                patch('gc.collect') as collect:
            self.assertFalse(memory_release.release())
        collect.assert_called_once_with()


class IntervalTest(unittest.TestCase):
    def test_the_default_is_a_minute(self):
        self.assertEqual(memory_release.interval_seconds({}), 60)

    def test_a_number_of_seconds(self):
        self.assertEqual(memory_release.interval_seconds(
            {'MAGE_MEMORY_RELEASE_SECONDS': '15'}), 15)

    def test_zero_and_off_turn_it_off(self):
        for value in ('0', 'off', 'OFF'):
            self.assertEqual(memory_release.interval_seconds(
                {'MAGE_MEMORY_RELEASE_SECONDS': value}), 0, value)

    def test_a_wrong_value_keeps_the_default_and_says_so(self):
        for value in ('soon', '-5'):
            with patch('builtins.print') as printed:
                self.assertEqual(memory_release.interval_seconds(
                    {'MAGE_MEMORY_RELEASE_SECONDS': value}), 60, value)
            self.assertIn('MAGE_MEMORY_RELEASE_SECONDS', printed.call_args[0][0])


MB = 2**20


class ReleaserTest(unittest.TestCase):
    def releaser(self, interval, now, rss):
        return memory_release.Releaser(interval, clock=lambda: now[0], resident=lambda: rss[0])

    def test_at_most_once_an_interval(self):
        now, rss = [1000.0], [100 * MB]
        releaser = self.releaser(60, now, rss)
        with patch.object(memory_release, 'release') as release:
            rss[0] = 200 * MB
            releaser.maybe()
            now[0] += 59
            releaser.maybe()
            self.assertEqual(release.call_count, 0)
            now[0] += 1
            releaser.maybe()
            releaser.maybe()
            self.assertEqual(release.call_count, 1)
            rss[0] = 300 * MB
            now[0] += 60
            releaser.maybe()
            self.assertEqual(release.call_count, 2)

    def test_only_when_the_memory_grew(self):
        # An idle server is not paused by a collection: a release only after it grew by
        # GROWTH_BYTES over the lowest it was since the last one.
        now, rss = [0.0], [200 * MB]
        releaser = self.releaser(60, now, rss)
        with patch.object(memory_release, 'release') as release:
            rss[0] = 200 * MB + memory_release.GROWTH_BYTES - 1
            releaser.check()
            release.assert_not_called()
            rss[0] = 150 * MB
            releaser.check()
            rss[0] = 150 * MB + memory_release.GROWTH_BYTES
            releaser.check()
            self.assertEqual(release.call_count, 1)
            # Once more at the next check: the last answer's objects were still held.
            rss[0] = 160 * MB
            releaser.check()
            self.assertEqual(release.call_count, 2)
            # Then the floor is what the release left.
            rss[0] = 160 * MB + memory_release.GROWTH_BYTES - 1
            releaser.check()
            self.assertEqual(release.call_count, 2)

    def test_releases_where_the_memory_cannot_be_read(self):
        releaser = memory_release.Releaser(60, resident=lambda: None)
        with patch.object(memory_release, 'release') as release:
            releaser.check()
        release.assert_called_once_with()

    def test_off(self):
        now, rss = [0.0], [0]
        releaser = self.releaser(0, now, rss)
        with patch.object(memory_release, 'release') as release:
            for _ in range(3):
                now[0] += 1000
                rss[0] += 100 * MB
                releaser.maybe()
        release.assert_not_called()

    def test_a_failure_does_not_reach_the_caller(self):
        releaser = memory_release.Releaser(1, resident=lambda: None)
        with patch.object(memory_release, 'release', side_effect=OSError('no')), \
                patch('builtins.print') as printed:
            releaser.check()
        self.assertIn('failed', printed.call_args[0][0])

    def test_resident_bytes(self):
        if not sys.platform.startswith('linux'):
            self.assertIsNone(memory_release.resident_bytes())
            return
        self.assertGreater(memory_release.resident_bytes(), 10 * MB)


class ServerTest(unittest.TestCase):
    def test_the_server_checks_every_interval(self):
        with patch('tornado.ioloop.PeriodicCallback') as periodic:
            started = memory_release.start_in_server({'MAGE_MEMORY_RELEASE_SECONDS': '30'})
        check, milliseconds = periodic.call_args[0]
        self.assertEqual(milliseconds, 30_000)
        self.assertEqual(check.__func__, memory_release.Releaser.check)
        periodic.return_value.start.assert_called_once_with()
        self.assertIs(started, periodic.return_value)

    def test_off_starts_nothing(self):
        with patch('tornado.ioloop.PeriodicCallback') as periodic:
            self.assertIsNone(
                memory_release.start_in_server({'MAGE_MEMORY_RELEASE_SECONDS': 'off'}))
        periodic.assert_not_called()

    def test_start_server_starts_it(self):
        import inspect

        from mage_ai.server import server

        self.assertIn('memory_release.start_in_server()', inspect.getsource(server))


class SchedulerTest(unittest.TestCase):
    def test_each_scheduler_pass_may_release(self):
        from mage_ai.orchestration.triggers.loop_time_trigger import LoopTimeTrigger

        class Stop(Exception):
            pass

        trigger = LoopTimeTrigger(trigger_interval=10)
        passes = MagicMock(side_effect=[None, None, Stop()])
        releaser = MagicMock()
        with patch.object(trigger, 'run', passes), patch.object(trigger, 'wait'), \
                patch.object(memory_release, 'Releaser', return_value=releaser):
            with self.assertRaises(Stop):
                trigger.start()
        self.assertEqual(releaser.maybe.call_count, 2)
