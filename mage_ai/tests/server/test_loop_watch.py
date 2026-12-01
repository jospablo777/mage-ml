"""The event loop watch names the code that blocked the server's event loop."""
import asyncio
import time
import unittest

from mage_ai.server.loop_watch import LoopWatch

# Long next to the limit and the watch's sampling: on a busy machine the whole process
# pauses (a stall in select, reported too) and the watch thread may wait its turn.
BLOCK_SECONDS = 1.0


def blocking_handler():
    time.sleep(BLOCK_SECONDS)


class LoopWatchTest(unittest.TestCase):
    def test_a_stall_is_reported_with_the_code_that_held_the_loop(self):
        reports = []

        async def scenario():
            watch = LoopWatch(asyncio.get_running_loop(), limit=0.3,
                              report=lambda seconds, stack: reports.append((seconds, stack)))
            watch.start()
            await asyncio.sleep(0.2)
            blocking_handler()
            await asyncio.sleep(0.3)
            watch.stop()

        asyncio.run(scenario())
        held = [(seconds, stack) for seconds, stack in reports if 'blocking_handler' in stack]
        self.assertEqual(len(held), 1, reports)
        seconds, stack = held[0]
        self.assertGreater(seconds, BLOCK_SECONDS - 0.1)
        self.assertIn('test_loop_watch.py', stack)

    def test_a_responsive_loop_reports_nothing(self):
        reports = []

        async def scenario():
            watch = LoopWatch(asyncio.get_running_loop(), limit=0.5,
                              report=lambda *args: reports.append(args))
            watch.start()
            for _ in range(10):
                await asyncio.sleep(0.03)
            watch.stop()

        asyncio.run(scenario())
        self.assertEqual(reports, [])
