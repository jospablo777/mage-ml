"""
A block that killed its kernel never sent the idle state that ends its run: the editor
showed it running without end and every run after it waited (I-879). The browser half is
frontend/tests/kernel_recovery.spec.ts.
"""
import asyncio
import json
import threading
import unittest
from queue import Empty
from types import SimpleNamespace
from unittest.mock import Mock, patch

from mage_ai.server.kernel_watch import KernelWatch, cause_of
from mage_ai.server.subscriber import get_messages
from mage_ai.server.websocket_server import WebSocketServer


def kernel(pid=100, alive=True, exit_code=None):
    process = Mock(poll=Mock(return_value=exit_code))
    return Mock(is_alive=Mock(return_value=alive),
                provisioner=SimpleNamespace(pid=pid, process=process))


class KernelWatchTest(unittest.TestCase):
    def watch(self, running):
        return KernelWatch(lambda: running)

    def test_the_cause_says_what_ended_the_kernel(self):
        self.assertEqual(cause_of(1), 'it exited with code 1')
        self.assertIn('more memory than the machine has', cause_of(-9))
        self.assertIn('library written in C', cause_of(-11))
        self.assertEqual(cause_of(-15), 'it was stopped by signal 15')
        self.assertEqual(cause_of(None), 'it stopped')

    def test_nothing_is_reported_while_the_kernel_serves_the_runs(self):
        running = []
        watch = self.watch(running)
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=kernel()):
            self.assertIsNone(watch.check())
            running.append('a')
            self.assertIsNone(watch.check())

    def test_a_kernel_that_stopped_ends_its_runs_and_is_started_again(self):
        running = []
        watch = self.watch(running)
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=kernel()):
            watch.check()
        running.extend(['a', 'b'])
        dead = kernel(alive=False, exit_code=-9)
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=dead):
            lost = watch.check()
        self.assertEqual(lost['msg_ids'], ['a', 'b'])
        self.assertTrue(lost['restart'])
        self.assertIn('signal 9', lost['cause'])

    def test_a_kernel_restarted_under_the_runs_ends_them(self):
        running = []
        watch = self.watch(running)
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=kernel(100)):
            watch.check()
        running.append('a')
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=kernel(200)):
            lost = watch.check()
            self.assertEqual((lost['cause'], lost['restart']), ('it was restarted', False))
            # Reported once.
            self.assertIsNone(watch.check())

    def test_a_kernel_that_exited_and_was_restarted_first_says_why_it_exited(self):
        # Jupyter's restarter could start the new kernel before the watch saw the old one
        # dead: the cause read "it was restarted", the exit code lost (I-915; CI's
        # kernel_recovery.spec.ts on a slower machine).
        running = []
        watch = self.watch(running)
        with patch('mage_ai.server.kernel_watch.get_active_kernel',
                   return_value=kernel(100, exit_code=1)):
            watch.check()
        running.append('a')
        with patch('mage_ai.server.kernel_watch.get_active_kernel', return_value=kernel(200)):
            lost = watch.check()
        self.assertEqual((lost['cause'], lost['restart']), ('it exited with code 1', False))


class EndLostRunsTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        WebSocketServer.clients = {self.client}
        WebSocketServer.running_executions_mapping = dict(
            a=dict(block_type='transformer', block_uuid='hang'),
            b=dict(block_type='transformer', block_uuid='queued'),
        )
        WebSocketServer.running_blocks = dict(a=dict(uuid='hang'))
        WebSocketServer.sent_runs = dict(a={}, b={})

    def tearDown(self):
        WebSocketServer.clients = set()
        WebSocketServer.running_blocks = dict()
        WebSocketServer.sent_runs = dict()

    def test_each_lost_run_gets_its_error_then_its_idle_state(self):
        WebSocketServer.end_lost_runs(dict(cause='it exited with code 1', msg_ids=['a', 'b']))
        sent = [json.loads(c.args[0]) for c in self.client.write_message.call_args_list]
        self.assertEqual([(m['uuid'], m.get('execution_state')) for m in sent], [
            ('hang', None), ('hang', 'idle'), ('queued', None), ('queued', 'idle'),
        ])
        self.assertIn('The kernel stopped while hang ran: it exited with code 1',
                      ''.join(sent[0]['data']))
        # Queued behind it, never started.
        self.assertIn('The kernel stopped before queued ran', ''.join(sent[2]['data']))
        self.assertEqual((WebSocketServer.running_blocks, WebSocketServer.sent_runs), ({}, {}))

    def sent(self):
        return [json.loads(c.args[0]) for c in self.client.write_message.call_args_list]

    def test_a_run_the_kernel_dropped_says_it_did_not_run(self):
        """Busy then idle without its code starting: queued behind a block that stopped
        with an error, the kernel aborted it, and its block showed a green check."""
        WebSocketServer.send_message(dict(execution_state='busy', msg_id='b'))
        WebSocketServer.send_message(dict(execution_state='idle', msg_id='b'))
        sent = self.sent()
        self.assertEqual([m.get('execution_state') for m in sent], ['busy', None, 'idle'])
        self.assertIn('Not run: the kernel dropped this run', ''.join(sent[1]['data']))
        self.assertNotIn('b', WebSocketServer.sent_runs)

    def test_a_run_that_started_ends_without_a_word(self):
        WebSocketServer.send_message(dict(msg_type='execute_input', msg_id='b'))
        WebSocketServer.send_message(dict(execution_state='idle', msg_id='b'))
        self.assertEqual([m.get('execution_state') for m in self.sent()], ['idle'])
        self.assertNotIn('b', WebSocketServer.sent_runs)


class ReaderTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_reader_checks_the_kernel_when_nothing_comes(self):
        reported = asyncio.Event()
        restarted = threading.Event()
        watch = Mock(
            check=Mock(return_value=dict(cause='x', msg_ids=['a'], restart=True)),
            restart=Mock(side_effect=lambda: restarted.set()),
        )
        client = Mock(get_iopub_msg=Mock(side_effect=Empty))
        with patch('mage_ai.server.subscriber.get_active_kernel_client', return_value=client):
            reader = asyncio.create_task(get_messages(
                lambda _: None, watch=watch, on_lost=lambda lost: reported.set()))
            try:
                await asyncio.wait_for(reported.wait(), timeout=3)
                # The restart runs on the reader's thread after on_lost; cancelling the
                # reader before that thread picks it up would drop it (a slow CI runner).
                await asyncio.wait_for(asyncio.to_thread(restarted.wait, 10), timeout=11)
            finally:
                reader.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await reader
        watch.restart.assert_called()
