"""
A trigger's occurrence is run once, whatever locks the schedulers hold (I-950,
SCHEDULER_RUST.md step C): the run is created with a claim of (trigger, execution date)
whose unique key makes a second scheduler's claim fail.
"""
import threading
from datetime import datetime, timezone
from unittest.mock import patch

from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.models.schedules import (
    PipelineRun,
    PipelineSchedule,
    PipelineScheduleOccurrence,
)
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class OccurrenceTests(DBTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        create_pipeline_with_blocks('occurrence pipeline', cls.repo_path)

    def setUp(self):
        super().setUp()
        self.schedule = PipelineSchedule.create(
            name=f'occurrences {self._testMethodName}',
            pipeline_uuid='occurrence_pipeline',
        )

    def runs(self, execution_date):
        return PipelineRun.query.filter(
            PipelineRun.pipeline_schedule_id == self.schedule.id,
            PipelineRun.execution_date == execution_date,
        ).all()

    def payload(self, execution_date):
        return dict(
            create_block_runs=False,
            execution_date=execution_date,
            pipeline_schedule_id=self.schedule.id,
            pipeline_uuid='occurrence_pipeline',
            prevent_duplicates=True,
        )

    def test_a_scheduled_run_carries_its_claim(self):
        date = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
        run = PipelineRun.create(**self.payload(date))
        claim = PipelineScheduleOccurrence.query.filter(
            PipelineScheduleOccurrence.pipeline_schedule_id == self.schedule.id,
        ).one()
        self.assertEqual(claim.pipeline_run_id, run.id)
        self.assertIn(':', claim.claimed_by)
        # The read check still answers first for a run that exists.
        self.assertIsNone(PipelineRun.create(**self.payload(date)))
        self.assertEqual(len(self.runs(date)), 1)

    def test_an_occurrence_claimed_elsewhere_is_not_run_again(self):
        # Another scheduler took the occurrence and has not written its run yet, or wrote
        # it in a transaction this one cannot see: the read check finds no run.
        date = datetime(2026, 12, 1, 11, tzinfo=timezone.utc)
        PipelineScheduleOccurrence.create(
            pipeline_schedule_id=self.schedule.id,
            execution_date=date,
            claimed_by='other-host:1',
        )
        self.assertIsNone(PipelineRun.create(**self.payload(date)))
        self.assertEqual(self.runs(date), [])

    def test_two_schedulers_racing_create_one_run(self):
        # Every lock off and the read check passed by both: only the claim decides.
        date = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
        barrier = threading.Barrier(2)
        results, errors = [], []
        # Made here: reading self.schedule.id in a thread refreshed the expired object through
        # this thread's session, from both threads at once (a flake under load).
        payload = self.payload(date)

        def scheduler():
            try:
                barrier.wait(timeout=10)
                results.append(PipelineRun.create(**payload))
            except Exception as error:  # noqa: BLE001 - reported below
                errors.append(error)
            finally:
                db_connection.session.remove()

        with patch.object(PipelineRun, 'query') as query:
            query.filter.return_value.first.return_value = None
            threads = [threading.Thread(target=scheduler) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=60)
        self.assertEqual(errors, [])
        self.assertEqual(sum(run is not None for run in results), 1, results)
        self.assertEqual(len(self.runs(date)), 1)

    def test_a_run_that_fails_to_save_leaves_no_claim(self):
        date = datetime(2026, 12, 1, 13, tzinfo=timezone.utc)
        with patch.object(PipelineRun, 'save', side_effect=RuntimeError('disk full')):
            with self.assertRaises(RuntimeError):
                PipelineRun.create(**self.payload(date))
        self.assertEqual(PipelineScheduleOccurrence.query.filter(
            PipelineScheduleOccurrence.pipeline_schedule_id == self.schedule.id,
        ).all(), [])
        # The next pass takes it.
        self.assertIsNotNone(PipelineRun.create(**self.payload(date)))

    def test_pending_changes_survive_a_lost_claim(self):
        date = datetime(2026, 12, 1, 14, tzinfo=timezone.utc)
        PipelineScheduleOccurrence.create(
            pipeline_schedule_id=self.schedule.id, execution_date=date, claimed_by='x:1',
        )
        self.schedule.description = 'changed before the run was made'
        self.assertIsNone(PipelineRun.create(**self.payload(date)))
        db_connection.session.expire_all()
        self.assertEqual(
            PipelineSchedule.get_by_id(self.schedule.id).description,
            'changed before the run was made',
        )

    def test_runs_without_prevent_duplicates_do_not_claim(self):
        # Retries, API and event triggers, restarted streaming runs.
        date = datetime(2026, 12, 1, 15, tzinfo=timezone.utc)
        payload = self.payload(date)
        payload['prevent_duplicates'] = False
        PipelineRun.create(**payload)
        PipelineRun.create(**payload)
        self.assertEqual(len(self.runs(date)), 2)
        self.assertEqual(PipelineScheduleOccurrence.query.filter(
            PipelineScheduleOccurrence.pipeline_schedule_id == self.schedule.id,
        ).all(), [])

    def test_deleting_a_trigger_deletes_its_claims(self):
        date = datetime(2026, 12, 1, 16, tzinfo=timezone.utc)
        PipelineRun.create(**self.payload(date))
        schedule_id = self.schedule.id
        self.schedule.delete()
        self.assertEqual(PipelineScheduleOccurrence.query.filter(
            PipelineScheduleOccurrence.pipeline_schedule_id == schedule_id,
        ).all(), [])

    def test_a_claimed_run_refuses_an_uncommitted_create(self):
        date = datetime(2026, 12, 1, 17, tzinfo=timezone.utc)
        payload = self.payload(date)
        payload['commit'] = False
        with self.assertRaises(ValueError):
            PipelineRun.create(**payload)

    def test_a_skipped_occurrence_is_claimed_too(self):
        # skip_if_previous_running: the occurrence is taken by a cancelled run, once.
        from mage_ai.data_preparation.models.pipeline import Pipeline
        from mage_ai.orchestration.triggers.utils import create_and_cancel_pipeline_run

        date = datetime(2026, 12, 1, 18, tzinfo=timezone.utc)
        pipeline = Pipeline.get('occurrence_pipeline')
        payload = dict(
            execution_date=date,
            pipeline_schedule_id=self.schedule.id,
            pipeline_uuid='occurrence_pipeline',
        )
        first = create_and_cancel_pipeline_run(pipeline, self.schedule, payload, claim=True)
        self.assertEqual(first.status, PipelineRun.PipelineRunStatus.CANCELLED)
        PipelineScheduleOccurrence.query.filter(
            PipelineScheduleOccurrence.pipeline_schedule_id == self.schedule.id,
        ).one()
        with patch.object(PipelineRun, 'query') as query:
            query.filter.return_value.first.return_value = None
            self.assertIsNone(
                create_and_cancel_pipeline_run(pipeline, self.schedule, payload, claim=True),
            )
        self.assertEqual(len(self.runs(date)), 1)
