"""
One scheduler per project across hosts without Redis (scheduler_lease.py): a lease row the
holder bumps, taken over only after it stops changing for the TTL by the taker's own clock.
"""
from unittest.mock import patch

from sqlalchemy.exc import OperationalError

from mage_ai.orchestration import scheduler_lease
from mage_ai.orchestration.db.models.schedules import SchedulerLease as Row
from mage_ai.orchestration.scheduler_lease import TTL_SECONDS, SchedulerLease
from mage_ai.tests.base_test import DBTestCase


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class SchedulerLeaseTest(DBTestCase):
    def setUp(self):
        super().setUp()
        Row.query.delete()
        self.clock = Clock()
        self.project = f'project-{self._testMethodName}'

    def lease(self):
        return SchedulerLease(self.project, clock=self.clock)

    def test_one_holds_and_the_other_waits_while_it_runs(self):
        first, second = self.lease(), self.lease()
        self.assertTrue(first.renew())
        with self.assertLogs(scheduler_lease.logger, level='ERROR') as logs:
            self.assertFalse(second.renew())
        self.assertIn(first.me, logs.output[0])
        # The holder keeps bumping: the waiting one never takes over, however long.
        for _ in range(20):
            self.clock.now += TTL_SECONDS / 2
            self.assertTrue(first.renew())
            self.assertFalse(second.renew())

    def test_a_silent_holder_is_taken_over_and_then_fenced(self):
        first, second = self.lease(), self.lease()
        self.assertTrue(first.renew())
        self.assertFalse(second.renew())
        self.clock.now += TTL_SECONDS - 1
        self.assertFalse(second.renew())
        self.clock.now += 2
        self.assertTrue(second.renew())
        # The first one comes back: its bump finds the lease taken, and it stops.
        with self.assertLogs(scheduler_lease.logger, level='ERROR'):
            self.assertFalse(first.renew())
        self.assertFalse(first.held)
        self.assertTrue(second.renew())

    def test_a_holder_that_cannot_renew_stops_before_it_can_be_taken_over(self):
        first, second = self.lease(), self.lease()
        self.assertTrue(first.renew())
        self.assertFalse(second.renew())
        broken = patch.object(scheduler_lease, 'update',
                              side_effect=OperationalError('UPDATE', {}, Exception('locked')))
        with patch.object(scheduler_lease, '_lease', first):
            for _ in range(8):
                self.clock.now += TTL_SECONDS / 6
                with broken, self.assertLogs(scheduler_lease.logger, level='ERROR'):
                    first.renew()
                taken = second.renew()
                self.assertFalse(taken and scheduler_lease.may_schedule(),
                                 'two schedulers may schedule at once')
            self.assertFalse(scheduler_lease.may_schedule())
        self.assertTrue(second.held)

    def test_a_release_hands_over_at_the_next_check(self):
        first, second = self.lease(), self.lease()
        self.assertTrue(first.renew())
        self.assertFalse(second.renew())
        first.release()
        self.assertTrue(second.renew())

    def test_two_takeovers_at_once_have_one_winner(self):
        holder, a, b = self.lease(), self.lease(), self.lease()
        self.assertTrue(holder.renew())
        self.assertFalse(a.renew())
        self.assertFalse(b.renew())
        self.clock.now += TTL_SECONDS + 1
        self.assertTrue(a.renew())
        # b saw the same (holder, version); its compare-and-swap names it and finds it gone.
        self.assertFalse(b.renew())
        self.assertEqual(Row.query.filter(Row.project == self.project).one().holder, a.me)

    def test_two_first_starts_at_once_have_one_winner(self):
        first, second = self.lease(), self.lease()
        real_select = scheduler_lease.select

        def nothing_there(*args, **kwargs):
            # Both read no row before either inserts.
            statement = real_select(*args, **kwargs)
            return statement.where(Row.__table__.c.project == '__none__')

        with patch.object(scheduler_lease, 'select', nothing_there):
            self.assertTrue(first.renew())
            self.assertFalse(second.renew())
        self.assertEqual(Row.query.filter(Row.project == self.project).count(), 1)

    def test_a_holder_killed_on_this_host_is_taken_over_at_once(self):
        # Restarted after an out-of-memory kill: no 30 s wait for its own old lease.
        import os
        import socket
        import subprocess
        import sys

        dead = subprocess.Popen([sys.executable, '-c', 'pass'])
        dead.wait()
        Row.create(project=self.project, holder=f'{socket.gethostname()}:{dead.pid}:abcd1234',
                   version=7)
        with self.assertLogs(scheduler_lease.logger, level='INFO') as logs:
            self.assertTrue(self.lease().renew())
        self.assertTrue(any('process on this host is gone' in line for line in logs.output))
        # A live holder on this host is still waited for.
        Row.query.delete()
        alive = f'{socket.gethostname()}:{os.getpid()}:x'
        Row.create(project=self.project, holder=alive, version=1)
        self.assertFalse(self.lease().renew())

    def test_passes_wait_without_the_lease(self):
        from mage_ai.orchestration.triggers.time_trigger import TimeTrigger

        class Trigger(TimeTrigger):
            def start(self):
                pass

        lease = self.lease()
        with patch.object(scheduler_lease, '_lease', lease), \
                patch('mage_ai.orchestration.triggers.time_trigger.schedule_all') as passes:
            Trigger().run()
            passes.assert_not_called()
            self.assertTrue(lease.renew())
            with patch('mage_ai.orchestration.triggers.time_trigger.check_sla'), \
                    patch('mage_ai.orchestration.triggers.time_trigger.check_datasets'), \
                    patch('mage_ai.orchestration.triggers.time_trigger.check_reports'):
                Trigger().run()
            passes.assert_called_once()

    def test_off_with_redis_or_when_turned_off(self):
        with patch('mage_ai.settings.server.REDIS_URL', 'redis://x'):
            self.assertFalse(scheduler_lease.enabled())
        with patch('mage_ai.settings.server.REDIS_URL', None), \
                patch.dict('os.environ', {'MAGE_SCHEDULER_LEASE': 'off'}):
            self.assertFalse(scheduler_lease.enabled())
        with patch('mage_ai.settings.server.REDIS_URL', None), \
                patch.dict('os.environ', {'MAGE_SCHEDULER_LEASE': 'on'}):
            self.assertTrue(scheduler_lease.enabled())
