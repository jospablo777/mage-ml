from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from freezegun import freeze_time

from mage_ai.orchestration.triggers import loop_time_trigger
from mage_ai.orchestration.triggers.loop_time_trigger import LoopTimeTrigger
from mage_ai.tests.base_test import DBTestCase, TestCase


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class LoopTimeTriggerTests(TestCase):
    @patch('mage_ai.orchestration.triggers.time_trigger.check_sla')
    @patch('mage_ai.orchestration.triggers.time_trigger.schedule_all')
    def test_run(self, mock_schedule_all, mock_check_sla):
        trigger = LoopTimeTrigger()
        trigger.run()
        mock_schedule_all.assert_called_once()
        mock_check_sla.assert_called_once()

    @patch('mage_ai.orchestration.triggers.time_trigger.check_reports')
    @patch('mage_ai.orchestration.triggers.time_trigger.check_datasets')
    @patch('mage_ai.orchestration.triggers.time_trigger.check_sla')
    @patch('mage_ai.orchestration.triggers.time_trigger.schedule_all')
    def test_a_step_that_fails_does_not_stop_the_others(self, *steps):
        """L-254: an error in one step ended the scheduler process, and the steps after
        it never ran."""
        schedule_all, check_sla, check_datasets, check_reports = steps
        check_sla.side_effect = TypeError('unsupported type for timedelta seconds')
        check_sla.__name__ = 'check_sla'
        with self.assertLogs('mage_ai.orchestration.triggers.time_trigger') as logs:
            LoopTimeTrigger().run()
        for step in steps:
            step.assert_called_once()
        self.assertIn('The scheduler step check_sla failed', logs.output[0])

    def wait(self, finished_at=None, due=None, wakeups='on'):
        """
        Waits from a run at 100 s; a job finishes at finished_at; a trigger is due in `due`
        seconds. Returns the end.
        """
        clock = FakeClock()
        job_manager = MagicMock()
        job_manager.jobs_finished.side_effect = lambda: (
            finished_at is not None and clock.now >= finished_at
        )
        trigger = LoopTimeTrigger(trigger_interval=10)
        trigger.last_run_time = clock.now
        with patch.object(loop_time_trigger.time, 'monotonic', clock.monotonic), \
                patch.object(loop_time_trigger.time, 'sleep', clock.sleep), \
                patch('mage_ai.orchestration.job_manager.get_job_manager',
                      return_value=job_manager), \
                patch.object(loop_time_trigger, 'seconds_to_next_due', return_value=due), \
                patch.dict('os.environ', {'MAGE_SCHEDULER_WAKEUPS': wakeups}):
            trigger.wait()
        return clock.now

    def test_waits_for_the_interval_without_finished_jobs(self):
        self.assertEqual(self.wait(), 110)

    def test_a_finished_job_ends_the_wait(self):
        self.assertAlmostEqual(self.wait(finished_at=103), 103, delta=0.25)

    def test_runs_are_at_least_a_second_apart(self):
        self.assertEqual(self.wait(finished_at=100), 101)

    def test_a_trigger_due_before_the_interval_ends_the_wait_at_its_time(self):
        # It started up to 10 s late (SCHEDULER_RUST.md step D).
        self.assertAlmostEqual(self.wait(due=3.0), 103.05, delta=0.01)

    def test_a_trigger_due_wakes_no_sooner_than_a_second_after_the_last_run(self):
        self.assertEqual(self.wait(due=0.2), 101)

    def test_a_trigger_due_after_the_interval_does_not_lengthen_the_wait(self):
        self.assertEqual(self.wait(due=25.0), 110)

    def test_wakeups_turned_off_wait_the_interval(self):
        self.assertEqual(self.wait(due=3.0, wakeups='off'), 110)


class NextDueTests(DBTestCase):
    def setUp(self):
        super().setUp()
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        for schedule in PipelineSchedule.query.all():
            schedule.delete()

    def schedule(self, **kwargs):
        from mage_ai.data_preparation.models.triggers import (
            ScheduleStatus,
            ScheduleType,
        )
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        options = dict(
            name=f'due {PipelineSchedule.query.count()}',
            pipeline_uuid='p',
            schedule_type=ScheduleType.TIME,
            start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            status=ScheduleStatus.ACTIVE,
        )
        options.update(kwargs)
        return PipelineSchedule.create(**options)

    def test_the_earliest_occurrence_of_the_active_time_triggers(self):
        from mage_ai.data_preparation.models.triggers import (
            ScheduleStatus,
            ScheduleType,
        )

        with freeze_time('2026-12-07 10:59:57'):
            self.assertIsNone(loop_time_trigger.seconds_to_next_due())
            self.schedule(schedule_interval='@hourly')
            self.schedule(schedule_interval='*/5 * * * *')
            # Left out: inactive, API, and landing-time triggers.
            self.schedule(schedule_interval='* * * * *', status=ScheduleStatus.INACTIVE)
            self.schedule(schedule_interval='* * * * *', schedule_type=ScheduleType.API)
            self.schedule(schedule_interval='@hourly', settings=dict(landing_time_enabled=True),
                          start_time=datetime(2026, 1, 1, 0, 59, 58, tzinfo=timezone.utc))
            self.assertAlmostEqual(loop_time_trigger.seconds_to_next_due(), 3.0, delta=0.01)

    def test_a_broken_trigger_is_skipped(self):
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        with freeze_time('2026-12-07 10:59:57'):
            self.schedule(schedule_interval='@hourly')
            with patch.object(PipelineSchedule, 'next_execution_date',
                              side_effect=[ValueError('bad cron')]):
                self.assertIsNone(loop_time_trigger.seconds_to_next_due())
