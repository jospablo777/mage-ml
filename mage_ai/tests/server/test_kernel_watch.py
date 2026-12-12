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


class UnansweredRunTest(unittest.TestCase):
    """
    A run the kernel never takes (I-939): in CI, after an interrupt, the kernel lived but did
    not answer the next run at all, and the editor showed the block running without end.
    """

    def setUp(self):
        from mage_ai.server import kernel_watch

        self.addCleanup(setattr, kernel_watch, '_interrupted_at', None)
        kernel_watch._interrupted_at = None
        self.now = [1000.0]
        patcher = patch('mage_ai.server.kernel_watch.time.monotonic',
                        side_effect=lambda: self.now[0])
        patcher.start()
        self.addCleanup(patcher.stop)
        self.waiting = []
        self.watch = KernelWatch(lambda: [m for m, _ in self.waiting],
                                 waiting=lambda: list(self.waiting))
        self.kernel = patch('mage_ai.server.kernel_watch.get_active_kernel',
                            return_value=kernel())
        self.kernel.start()
        self.addCleanup(self.kernel.stop)

    def status(self, state):
        self.watch.seen(dict(msg_type='status', content=dict(execution_state=state)))

    def interrupt(self):
        from mage_ai.server import kernel_watch

        kernel_watch.interrupted()

    def test_a_kernel_stuck_busy_after_an_interrupt_is_restarted(self):
        # CI (03b322ac9, 3 of 3 attempts): the KeyboardInterrupt came back, then no idle, and
        # the next block waited behind the interrupted one without end.
        self.status('busy')
        self.now[0] += 2
        self.interrupt()
        self.watch.seen(dict(msg_type='error', content=dict(ename='KeyboardInterrupt')))
        self.waiting.append(('next', self.now[0]))
        self.now[0] += 29
        self.assertIsNone(self.watch.check())
        self.now[0] += 2
        lost = self.watch.check()
        self.assertEqual(lost['msg_ids'], ['next'])
        self.assertTrue(lost['restart'])
        self.assertIn('did not recover from the interrupt', lost['cause'])

    def test_an_interrupt_before_the_kernel_turned_busy_is_not_a_stuck_kernel(self):
        # Interrupted earlier, idle since, then a long block: quiet and busy is that block.
        self.status('busy')
        self.interrupt()
        self.now[0] += 1
        self.status('idle')
        self.now[0] += 1
        self.status('busy')
        self.waiting.append(('queued', self.now[0]))
        self.now[0] += 600
        self.assertIsNone(self.watch.check())

    def test_an_idle_kernel_that_sends_nothing_back_ends_the_run_and_is_restarted(self):
        self.status('idle')
        self.waiting.append(('next', self.now[0]))
        self.now[0] += 29
        self.assertIsNone(self.watch.check())
        self.now[0] += 2
        lost = self.watch.check()
        self.assertEqual(lost['msg_ids'], ['next'])
        self.assertTrue(lost['restart'])
        self.assertIn('did not take the run', lost['cause'])
        # Reported once, not every second after.
        self.assertIsNone(self.watch.check())

    def usage_poll(self):
        # The editor's usage request every 5 seconds: busy, then idle, on the control channel.
        for state in ('busy', 'idle'):
            self.watch.seen(dict(msg_type='status', content=dict(execution_state=state),
                                 parent_header=dict(msg_type='usage_request')))

    def test_the_editors_usage_requests_do_not_hide_a_run_that_was_not_taken(self):
        # CI (754c8f0a1, 3 of 3 attempts): after the interrupt the kernel went idle, the next
        # run got nothing back for 90 s, and the usage answers every 5 s kept the watch quiet.
        self.watch.seen(dict(msg_type='status', content=dict(execution_state='idle'),
                             parent_header=dict(msg_type='execute_request')))
        self.waiting.append(('next', self.now[0]))
        for _ in range(5):
            self.now[0] += 5
            self.usage_poll()
            self.assertIsNone(self.watch.check())
        self.now[0] += 6
        self.usage_poll()
        lost = self.watch.check()
        self.assertEqual(lost['msg_ids'], ['next'])
        self.assertIn('did not take the run', lost['cause'])

    def test_a_usage_request_during_a_long_block_does_not_make_the_kernel_idle(self):
        self.watch.seen(dict(msg_type='status', content=dict(execution_state='busy'),
                             parent_header=dict(msg_type='execute_request')))
        self.waiting.append(('queued', self.now[0]))
        self.usage_poll()
        self.now[0] += 600
        self.assertIsNone(self.watch.check())

    def test_a_run_queued_behind_a_busy_kernel_is_not_reported(self):
        # A long block, or a whole pipeline run in the kernel: busy, quiet for minutes.
        self.status('busy')
        self.waiting.append(('queued', self.now[0]))
        self.now[0] += 600
        self.assertIsNone(self.watch.check())

    def test_an_old_quiet_kernel_gets_the_whole_wait_from_when_the_run_was_sent(self):
        # Idle for an hour, then a run: the wait counts from the run, not the last message.
        self.status('idle')
        self.now[0] += 3600
        self.waiting.append(('new', self.now[0]))
        self.now[0] += 5
        self.assertIsNone(self.watch.check())

    def test_anything_from_the_kernel_restarts_the_wait(self):
        self.status('idle')
        self.waiting.append(('next', self.now[0]))
        self.now[0] += 25
        self.watch.seen(dict(msg_type='stream', content=dict(text='x')))
        self.now[0] += 25
        self.assertIsNone(self.watch.check())

    def test_runs_sent_while_the_kernel_was_replaced_end_too(self):
        # Sent to the old kernel during the restart: they would wait without end.
        self.status('idle')
        self.waiting.append(('next', self.now[0]))
        self.now[0] += 31
        self.assertTrue(self.watch.check())
        self.waiting.clear()
        self.waiting.append(('during', self.now[0] + 1))

        def restart():
            self.now[0] += 5

        with patch('mage_ai.server.kernel_watch.restart_kernel', side_effect=restart):
            self.watch.restart()
        self.waiting.append(('after', self.now[0] + 1))
        left = self.watch.left_by_restart()
        self.assertEqual(left['msg_ids'], ['during'])
        self.assertFalse(left['restart'])
        self.assertIn('being replaced by a new kernel', left['cause'])

    def test_the_server_lists_the_runs_the_kernel_has_not_started(self):
        sent = dict(a=dict(sent_at=1.0), b=dict(sent_at=2.0, started=True),
                    c=dict(sent_at=3.0))
        with patch.object(WebSocketServer, 'sent_runs', sent), \
                patch.object(WebSocketServer, 'running_blocks', dict(c={})):
            self.assertEqual(WebSocketServer.waiting_runs(), [('a', 1.0)])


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


class KernelReadyTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_run_waits_while_the_kernel_is_replaced(self):
        # Sent during the restart, a run went to the old kernel and never answered (I-939).
        import threading

        from mage_ai.server import active_kernel

        replaced = threading.Event()
        order = []

        def slow_restart(**kwargs):
            order.append('restart started')
            replaced.wait(5)
            order.append('restart done')

        with patch.object(active_kernel.active_kernel.kernel, 'restart_kernel',
                          side_effect=slow_restart), \
                patch.object(active_kernel, '_replace_client'), \
                patch.object(active_kernel.active_kernel.kernel, 'client'):
            restarting = asyncio.create_task(asyncio.to_thread(active_kernel.restart_kernel))
            for _ in range(500):
                if order:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(order, ['restart started'])
            waiting = asyncio.create_task(active_kernel.wait_until_kernel_ready(timeout=5))
            await asyncio.sleep(0.2)
            self.assertFalse(waiting.done())
            replaced.set()
            self.assertTrue(await waiting)
            await restarting
        self.assertEqual(order, ['restart started', 'restart done'])
        self.assertTrue(active_kernel.kernel_ready.is_set())


class StacksBeforeReplacingTest(unittest.TestCase):
    """A kernel that stopped taking runs prints its threads' stacks before it is replaced
    (I-939); only a kernel MageML started with the handler gets the signal."""

    def test_the_python_kernel_starts_with_the_handler_and_others_without(self):
        from mage_ai.server.active_kernel import _kernel_arguments
        from mage_ai.server.kernels import KernelName

        arguments = _kernel_arguments(KernelName.PYTHON3)
        self.assertTrue(any('faulthandler' in a for a in arguments), arguments)
        self.assertEqual(_kernel_arguments(KernelName.PYSPARK), [])

    def test_the_python_kernel_keeps_no_ipython_history(self):
        # Each block run wrote its code to ~/.ipython's history database, which grew without
        # end and cost 1 ms to 30 ms a run.
        from mage_ai.server.active_kernel import _kernel_arguments
        from mage_ai.server.kernels import KernelName

        self.assertIn('--HistoryManager.enabled=False', _kernel_arguments(KernelName.PYTHON3))

    def test_the_signal_goes_only_to_a_kernel_started_with_the_handler(self):
        from unittest.mock import patch

        from mage_ai.server import kernel_watch
        from mage_ai.server.active_kernel import active_kernel

        saved = active_kernel.stacks_on_signal
        self.addCleanup(setattr, active_kernel, 'stacks_on_signal', saved)
        with patch.object(kernel_watch.os, 'kill') as kill, \
                patch.object(kernel_watch.time, 'sleep'):
            active_kernel.stacks_on_signal = False
            kernel_watch.dump_kernel_stacks(4321)
            kill.assert_not_called()
            active_kernel.stacks_on_signal = True
            kernel_watch.dump_kernel_stacks(None)
            kill.assert_not_called()
            kernel_watch.dump_kernel_stacks(4321)
            kill.assert_called_once_with(4321, kernel_watch.STACKS_SIGNAL)
