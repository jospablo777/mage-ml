"""
The kernel guard (kernel_watch.py) against a real ipykernel: the message flows its rules
read are the kernel's own, not mocks. Replaces the e2e test that froze the kernel from
inside it (I-942, unreliable in the browser): here the test freezes it from outside.

1. A kernel stopped after a run (I-939: alive, idle, answering nothing): the next run is
   reported as not taken, and a restart gives a kernel that runs.
2. A kernel stuck busy after an interrupt (I-957: the KeyboardInterrupt comes back, no idle):
   the next run is reported as the kernel not recovering from the interrupt; a long block
   that was not interrupted is never reported.
"""
import os
import signal
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from mage_ai.server import kernel_watch
from mage_ai.server.kernel_watch import KernelWatch

QUIET = 2.0


@unittest.skipIf(sys.platform == 'win32', 'SIGSTOP')
class RealKernelGuardTest(unittest.TestCase):
    def setUp(self):
        from jupyter_client import KernelManager

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.manager = KernelManager(connection_file=os.path.join(folder.name, 'kernel.json'))
        self.manager.start_kernel(cwd=folder.name)
        self.addCleanup(self.shutdown)
        self.client = self.manager.blocking_client()
        self.client.start_channels()
        self.addCleanup(self.client.stop_channels)
        self.client.wait_for_ready(timeout=60)

        self.lock = threading.Lock()
        self.sent = {}       # msg_id -> time.monotonic() when sent, until the kernel starts it
        self.running = set()
        self.watch = KernelWatch(self.running_ids, waiting=self.waiting)
        self.stop = threading.Event()
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()
        self.addCleanup(self.stop.set)
        for patcher in (
            patch.object(kernel_watch, 'UNANSWERED_SECONDS', QUIET),
            patch('mage_ai.server.kernel_watch.get_active_kernel', lambda: self.manager),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        kernel_watch._interrupted_at = None
        self.addCleanup(setattr, kernel_watch, '_interrupted_at', None)

    def shutdown(self):
        if self.manager.has_kernel:
            try:
                os.kill(self.manager.provisioner.pid, signal.SIGCONT)
            except Exception:
                pass
            self.manager.shutdown_kernel(now=True)

    def running_ids(self):
        with self.lock:
            return list(self.running)

    def waiting(self):
        with self.lock:
            return list(self.sent.items())

    def read(self):
        # As the server's reader: every iopub message to the watch; a run is started when
        # the kernel says busy for it, and done when it says idle for it.
        while not self.stop.is_set():
            try:
                message = self.client.get_iopub_msg(timeout=0.1)
            except Exception:
                continue
            self.watch.seen(message)
            parent = (message.get('parent_header') or {}).get('msg_id')
            if message.get('msg_type') == 'status':
                state = message['content']['execution_state']
                with self.lock:
                    if state == 'busy' and parent in self.sent:
                        self.sent.pop(parent)
                        self.running.add(parent)
                    elif state == 'idle':
                        self.running.discard(parent)

    def execute(self, code: str) -> str:
        with self.lock:
            msg_id = self.client.execute(code)
            self.sent[msg_id] = time.monotonic()
            self.running.add(msg_id)
        return msg_id

    def wait_for(self, predicate, timeout=30.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            found = predicate()
            if found:
                return found
            time.sleep(0.05)
        return None

    def test_a_stopped_kernel_is_reported_and_a_restart_runs_again(self):
        first = self.execute('x = 1')
        self.assertTrue(self.wait_for(lambda: first not in self.running_ids()))
        self.assertTrue(self.wait_for(lambda: self.watch.state == 'idle'))
        os.kill(self.manager.provisioner.pid, signal.SIGSTOP)
        second = self.execute('x + 1')
        # Quiet for less than the wait: nothing reported.
        time.sleep(QUIET / 2)
        self.assertIsNone(self.watch.check())
        lost = self.wait_for(self.watch.check, timeout=QUIET * 5)
        self.assertIsNotNone(lost)
        self.assertEqual(lost['msg_ids'], [second])
        self.assertTrue(lost['restart'])
        self.assertIn('did not take the run', lost['cause'])
        # A new kernel runs blocks again, through a client of its own: the reader stops
        # first, as a zmq socket must not be read from two threads (a garbled message under
        # load otherwise).
        self.stop.set()
        self.reader.join(timeout=10)
        os.kill(self.manager.provisioner.pid, signal.SIGCONT)
        self.manager.restart_kernel(now=True)
        client = self.manager.blocking_client()
        client.start_channels()
        try:
            client.wait_for_ready(timeout=60)
            reply = client.execute_interactive('assert 1 + 1 == 2', timeout=30)
        finally:
            client.stop_channels()
        self.assertEqual(reply['content']['status'], 'ok')

    def test_a_kernel_that_answers_usage_requests_but_takes_no_run_is_reported(self):
        # CI (754c8f0a1, I-965): idle after the interrupt, the kernel answered the editor's
        # usage request every 5 seconds on its control thread but never took the next run.
        # Here its main loop is blocked after the run ends: idle, control alive, shell not.
        first = self.execute(
            'import asyncio, time\n'
            'asyncio.get_running_loop().call_later(0.3, time.sleep, 3600)\n'
        )
        self.assertTrue(self.wait_for(lambda: first not in self.running_ids()))
        self.assertTrue(self.wait_for(lambda: self.watch.state == 'idle'))
        time.sleep(0.6)
        polling = threading.Event()

        def poll():
            control = self.manager.blocking_client()
            control.start_channels(shell=False, iopub=False, stdin=False, hb=False)
            try:
                while not polling.is_set():
                    control.control_channel.send(control.session.msg('usage_request', {}))
                    control.control_channel.get_msg(timeout=5)
                    polling.wait(QUIET / 4)
            finally:
                control.stop_channels()

        poller = threading.Thread(target=poll, daemon=True)
        poller.start()
        self.addCleanup(poller.join, 10)
        self.addCleanup(polling.set)
        second = self.execute('1 + 1')
        lost = self.wait_for(self.watch.check, timeout=QUIET * 5)
        self.assertIsNotNone(lost)
        self.assertEqual(lost['msg_ids'], [second])
        self.assertIn('did not take the run', lost['cause'])

    def test_a_kernel_stuck_after_an_interrupt_is_reported(self):
        stubborn = self.execute(
            'import time\n'
            'while True:\n'
            '    try:\n'
            '        time.sleep(0.05)\n'
            '    except KeyboardInterrupt:\n'
            '        print("interrupted, going on", flush=True)\n'
        )
        self.assertTrue(self.wait_for(lambda: stubborn not in dict(self.waiting())))
        self.assertTrue(self.wait_for(lambda: self.watch.state == 'busy'))
        # Busy and not interrupted: a long block, never reported.
        queued = self.execute('1')
        time.sleep(QUIET * 1.5)
        self.assertIsNone(self.watch.check())
        kernel_watch.interrupted()
        self.manager.interrupt_kernel()
        lost = self.wait_for(self.watch.check, timeout=QUIET * 6)
        self.assertIsNotNone(lost)
        self.assertEqual(lost['msg_ids'], [queued])
        self.assertIn('did not recover from the interrupt', lost['cause'])


if __name__ == '__main__':
    unittest.main()
