"""
scripts/ci/stop_server.py: a server CI started stops on SIGTERM with every process it
started; one that leaves a process behind fails the step, with the process named and
killed.
"""
import importlib.util
import subprocess
import sys
import time
import unittest
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    'stop_server', ROOT / 'scripts' / 'ci' / 'stop_server.py',
)
stop_server = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(stop_server)

# A server with one child in a session of its own, as Jupyter starts kernels. On SIGTERM
# it stops its child (clean) or leaves it running (leaky).
SERVER = '''
import signal, subprocess, sys, time
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'],
                         start_new_session=True)
def stop(*_):
    if sys.argv[1] == 'clean':
        child.terminate()
        child.wait()
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
print(child.pid, flush=True)
time.sleep(120)
'''


@unittest.skipIf(sys.platform == 'win32', 'SIGTERM')
class StopServerTest(unittest.TestCase):
    def start(self, mode):
        server = subprocess.Popen([sys.executable, '-c', SERVER, mode], stdout=subprocess.PIPE,
                                  text=True)
        child = int(server.stdout.readline())
        self.addCleanup(self.kill, server.pid, child)
        return server, child

    def kill(self, *pids):
        for pid in pids:
            try:
                psutil.Process(pid).kill()
            except psutil.NoSuchProcess:
                pass

    def gone(self, pid):
        try:
            return psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
        except psutil.NoSuchProcess:
            return True

    def test_a_server_that_stops_its_processes_passes(self):
        server, child = self.start('clean')
        self.assertEqual(stop_server.stop(server.pid, timeout=10), 0)
        server.wait(5)
        self.assertTrue(self.gone(child))

    def test_a_process_left_behind_fails_and_is_killed(self):
        server, child = self.start('leaky')
        started = time.monotonic()
        self.assertEqual(stop_server.stop(server.pid, timeout=2), 1)
        self.assertLess(time.monotonic() - started, 10)
        deadline = time.monotonic() + 5
        while not self.gone(child) and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(self.gone(child))

    def test_a_server_already_ended_passes(self):
        server = subprocess.Popen([sys.executable, '-c', 'pass'])
        server.wait()
        self.assertEqual(stop_server.stop(server.pid, timeout=1), 0)


if __name__ == '__main__':
    unittest.main()
