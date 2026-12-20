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
import asyncio, multiprocessing, os, signal, sys, threading, time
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


def sleep_quietly():
    # Off the test's pipes, so reading them ends when the server does.
    null = os.open(os.devnull, os.O_WRONLY)
    os.dup2(null, 1)
    os.dup2(null, 2)
    time.sleep(60)


async def main():
    server.stop_main_task_on_terminate()
    threading.Thread(target=spin_forever, name='spinner').start()
    asyncio.get_running_loop().call_later(0.5, os.kill, os.getpid(), stop)
    await asyncio.sleep(60)


if __name__ == '__main__':
    child = multiprocessing.get_context('fork').Process(target=sleep_quietly)
    child.start()
    print(f'child {child.pid}', flush=True)
    signal.signal(signal.SIGTERM, server._exit_on_terminate)
    try:
        asyncio.run(main())
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        pass
    finally:
        print(f'stopping {time.time()}', flush=True)
        server._shut_down()
        print('shut down', flush=True)
"""


@unittest.skipIf(sys.platform == 'win32', 'SIGTERM is POSIX')
class ShutdownWatchdogTest(unittest.TestCase):
    """
    L-277: after SIGTERM a server logged "Stop scheduler." and then kept one thread at 100%
    CPU for 16 minutes, answering nothing, until it was killed (L-067). A shutdown that
    does not end in MAGE_SHUTDOWN_TIMEOUT_SECONDS now prints every thread's stack, kills
    the processes the server started and exits with 1.
    """

    def _start(self, timeout: str, *args):
        process = subprocess.Popen(
            [sys.executable, '-c', SHUTDOWN_HANGS, *args],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=ROOT, text=True,
            env=dict(os.environ, PYTHONPATH=ROOT, MAGE_SHUTDOWN_TIMEOUT_SECONDS=timeout),
        )
        self.addCleanup(self._kill, process)
        return process

    def _kill(self, process):
        if process.poll() is None:
            process.kill()
            process.wait(10)
        for stream in (process.stdout, process.stderr):
            stream.close()

    def _line(self, process, prefix: str) -> str:
        for line in process.stdout:
            if line.startswith(prefix):
                return line
        self.fail(f'No line "{prefix}": {process.stderr.read()[-2000:]}')

    def _run(self, stop: str, *args):
        process = self._start('2', stop, *args)
        child = int(self._line(process, 'child').split()[1])
        stopping = float(self._line(process, 'stopping').split()[1])
        try:
            process.wait(40)
        except subprocess.TimeoutExpired:
            self.fail(f'The process still ran 40 s after {stop}.')
        ended = time.time()
        stderr = process.stderr.read()
        return process.returncode, stderr, ended - stopping, child

    def test_a_shutdown_that_hangs_after_sigterm_exits_with_the_stacks(self):
        code, stderr, took, _ = self._run('SIGTERM')
        self.assertEqual(code, 1, stderr[-2000:])
        self.assertLess(took, 2 + 5)
        self.assertIn('did not stop in 2 s', stderr)
        self.assertIn('spinner', stderr)
        self.assertIn('spin_forever', stderr)

    def test_a_shutdown_that_hangs_after_sigint_exits_with_the_stacks(self):
        code, stderr, took, _ = self._run('SIGINT')
        self.assertEqual(code, 1, stderr[-2000:])
        self.assertLess(took, 2 + 5)
        self.assertIn('spin_forever', stderr)

    def test_the_processes_the_server_started_are_killed_before_it_exits(self):
        code, stderr, _, child = self._run('SIGTERM')
        self.assertEqual(code, 1, stderr[-2000:])
        if not _gone_within(child, 3):
            os.kill(child, signal.SIGKILL)
            self.fail(f"The server's child {child} outlived it.")

    def test_a_second_sigterm_while_stopping_exits_at_once(self):
        process = self._start('20', 'SIGTERM')
        child = int(self._line(process, 'child').split()[1])
        self._line(process, 'shut down')
        signalled = time.monotonic()
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            self.fail('A second SIGTERM did not end the process.')
        stderr = process.stderr.read()
        self.assertLess(time.monotonic() - signalled, 3)
        self.assertEqual(process.returncode, 1, stderr[-2000:])
        self.assertIn('SIGTERM again', stderr)
        self.assertIn('spin_forever', stderr)
        self.assertTrue(_gone_within(child, 3), f"The server's child {child} outlived it.")

    def test_a_thread_that_holds_the_gil_is_cut_by_faulthandler_5_s_later(self):
        code, stderr, took, child = self._run('SIGTERM', 'gil')
        if _alive_pid(child):
            # faulthandler cannot kill the children: the module says so.
            os.kill(child, signal.SIGKILL)
        self.assertEqual(code, 1, stderr[-2000:])
        self.assertLess(took, 2 + 5 + 5)
        self.assertIn('Timeout', stderr)
        self.assertIn('spin_forever', stderr)


def _gone_within(pid: int, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not _alive_pid(pid):
            return True
        time.sleep(0.1)
    return not _alive_pid(pid)


def _alive_pid(pid: int) -> bool:
    try:
        return _alive(psutil.Process(pid))
    except psutil.NoSuchProcess:
        return False
