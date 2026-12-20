"""
A stopped web server leaves none of its processes behind.

A scheduler that outlived its server kept running pipelines next to the scheduler of the
next server, so block runs ran twice and failed writing their outputs.
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request

import psutil

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def _descendants(pid):
    try:
        return psutil.Process(pid).children(recursive=True)
    except psutil.NoSuchProcess:
        return []


def _alive(process: psutil.Process) -> bool:
    try:
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


@unittest.skipIf(sys.platform == 'win32', 'SIGTERM is POSIX')
class ServerShutdownTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp()
        self.port = _free_port()
        env = dict(
            os.environ,
            DISABLE_AUTO_BROWSER_OPEN='1',
            DISABLE_USAGE_STATISTICS='1',
            MAGE_DATA_DIR=os.path.join(self.directory, 'data'),
            PYTHONPATH=ROOT,
        )
        env.pop('REQUIRE_USER_AUTHENTICATION', None)
        self.server = subprocess.Popen(
            [
                sys.executable,
                os.path.join(ROOT, 'mage_ai', 'cli', 'main.py'),
                'start',
                os.path.join(self.directory, 'project'),
                '--host',
                '127.0.0.1',
                '--port',
                str(self.port),
            ],
            cwd=self.directory,
            env=env,
            stderr=subprocess.STDOUT,
            stdout=subprocess.DEVNULL,
        )

    def tearDown(self):
        for process in _descendants(self.server.pid):
            try:
                process.kill()
            except psutil.NoSuchProcess:
                pass
        if self.server.poll() is None:
            self.server.kill()
        self.server.wait(10)
        shutil.rmtree(self.directory, ignore_errors=True)

    def _wait_until_serving(self):
        deadline = time.monotonic() + 180
        url = f'http://127.0.0.1:{self.port}/api/status'
        while time.monotonic() < deadline:
            self.assertIsNone(self.server.poll(), 'The server exited while starting.')
            try:
                with urllib.request.urlopen(url, timeout=2):
                    pass
            except OSError:
                time.sleep(1)
                continue
            # The scheduler starts its job queue a moment after the server answers.
            deadline_children = time.monotonic() + 60
            while time.monotonic() < deadline_children and len(
                _descendants(self.server.pid)
            ) < 2:
                time.sleep(0.5)
            return _descendants(self.server.pid)
        self.fail('The server did not start.')

    def _assert_all_gone(self, processes, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            alive = [process for process in processes if _alive(process)]
            if not alive:
                return
            time.sleep(0.5)
        self.fail(
            'Processes left behind: '
            + ', '.join(f'{p.pid} {" ".join(p.cmdline())[:120]}' for p in alive)
        )

    def test_sigterm_stops_the_scheduler_and_its_processes(self):
        children = self._wait_until_serving()
        self.assertTrue(children)

        self.server.send_signal(signal.SIGTERM)
        self.server.wait(60)

        self._assert_all_gone(children)

    def test_killed_server_leaves_no_processes(self):
        children = self._wait_until_serving()
        self.assertTrue(children)

        self.server.kill()
        self.server.wait(10)

        self._assert_all_gone(children)


# SIGTERM arrives while a finalizer runs; the server must still stop.
SIGNAL_IN_FINALIZER = """
import asyncio, gc, os, signal, sys, time
from mage_ai.server import server

class Collected:
    def __del__(self):
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.2)

async def main():
    server.stop_main_task_on_terminate()
    item = Collected()
    item.cycle = item
    del item
    gc.collect()
    await asyncio.sleep(20)

signal.signal(signal.SIGTERM, server._exit_on_terminate)
try:
    asyncio.run(main())
except asyncio.CancelledError:
    print('stopped' if server._terminated else 'cancelled')
"""


@unittest.skipIf(sys.platform == 'win32', 'SIGTERM is POSIX')
class TerminateInFinalizerTest(unittest.TestCase):
    def test_sigterm_during_a_finalizer_stops_the_event_loop(self):
        """
        The handler raised SystemExit; Python ignores exceptions raised in __del__, and a
        server stopped while a zmq context was collected kept running.
        """
        started = time.monotonic()
        result = subprocess.run(
            [sys.executable, '-c', SIGNAL_IN_FINALIZER],
            capture_output=True, cwd=ROOT, env=dict(os.environ, PYTHONPATH=ROOT),
            text=True, timeout=60,
        )
        self.assertEqual(result.stdout.strip(), 'stopped', result.stderr[-2000:])
        self.assertLess(time.monotonic() - started, 15)


# A thread that ignores the stop keeps the process alive at exit (L-277).
SHUTDOWN_HANGS = """
import asyncio, os, signal, sys, threading, time
from mage_ai.server import server

server.scheduler_manager.stop_scheduler = lambda: None
stop = getattr(signal, sys.argv[1])

def spin_forever():
    if sys.argv[2:] == ['gil']:
        # C code that never releases the GIL, from after the shutdown began.
        time.sleep(1.5)
        sum(range(10**15))
    while True:
        pass

async def main():
    server.stop_main_task_on_terminate()
    threading.Thread(target=spin_forever, name='spinner').start()
    asyncio.get_running_loop().call_later(0.5, os.kill, os.getpid(), stop)
    await asyncio.sleep(60)

signal.signal(signal.SIGTERM, server._exit_on_terminate)
try:
    asyncio.run(main())
except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
    pass
finally:
    print(f'stopping {time.time()}', flush=True)
    server._shut_down()
"""


@unittest.skipIf(sys.platform == 'win32', 'SIGTERM is POSIX')
class ShutdownWatchdogTest(unittest.TestCase):
    """
    L-277: after SIGTERM a server logged "Stop scheduler." and then kept one thread at 100%
    CPU for 16 minutes, answering nothing, until it was killed (L-067). A shutdown that
    does not end in MAGE_SHUTDOWN_TIMEOUT_SECONDS now prints every thread's stack and
    exits with 1.
    """

    def _run(self, stop: str, *args):
        try:
            result = subprocess.run(
                [sys.executable, '-c', SHUTDOWN_HANGS, stop, *args],
                capture_output=True, cwd=ROOT, text=True, timeout=40,
                env=dict(os.environ, PYTHONPATH=ROOT, MAGE_SHUTDOWN_TIMEOUT_SECONDS='2'),
            )
        except subprocess.TimeoutExpired:
            self.fail(f'The process still ran 40 s after {stop}.')
        ended = time.time()
        stopping = [line for line in result.stdout.splitlines() if line.startswith('stopping')]
        self.assertTrue(stopping, result.stdout[-2000:] + result.stderr[-2000:])
        return result, ended - float(stopping[0].split()[1])

    def test_a_shutdown_that_hangs_after_sigterm_exits_with_the_stacks(self):
        result, took = self._run('SIGTERM')
        self.assertEqual(result.returncode, 1, result.stderr[-2000:])
        self.assertLess(took, 2 + 5)
        self.assertIn('did not stop in 2 s', result.stderr)
        self.assertIn('spinner', result.stderr)
        self.assertIn('spin_forever', result.stderr)

    def test_a_shutdown_that_hangs_after_sigint_exits_with_the_stacks(self):
        result, took = self._run('SIGINT')
        self.assertEqual(result.returncode, 1, result.stderr[-2000:])
        self.assertLess(took, 2 + 5)
        self.assertIn('spin_forever', result.stderr)

    def test_a_thread_that_holds_the_gil_is_cut_by_faulthandler_5_s_later(self):
        result, took = self._run('SIGTERM', 'gil')
        self.assertEqual(result.returncode, 1, result.stderr[-2000:])
        self.assertLess(took, 2 + 5 + 5)
        self.assertIn('Timeout', result.stderr)
        self.assertIn('spin_forever', result.stderr)
