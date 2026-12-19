"""
A run whose start met a locked database (SQLite under contention) or a dropped connection
was failed for good: "The run did not start: OperationalError: database is locked". It
never ran, and its data was not loaded (L-225, 2 runs of 800 in the SQLite probe after
L-224). Such a run now stays waiting and starts on a later pass; after
START_DATABASE_ERRORS passes in a row it fails with the reason, as other start errors do.
"""
from datetime import datetime
from unittest.mock import patch

import sqlalchemy

from mage_ai.orchestration import pipeline_scheduler_original
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler, schedule_all
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


def locked(*args, **kwargs):
    raise sqlalchemy.exc.OperationalError('UPDATE pipeline_run', {},
                                          Exception('database is locked'))


class RunStartThroughLocksTest(DBTestCase):
    def setUp(self):
        super().setUp()
        pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        self.schedule = PipelineSchedule.create(
            name='hourly', pipeline_uuid=pipeline.uuid, schedule_interval='@hourly',
            schedule_type='time', status='active', start_time=datetime(2026, 1, 1),
        )
        pipeline_scheduler_original.START_FAILURES.clear()

    def the_run(self):
        (run,) = PipelineRun.query.filter(
            PipelineRun.pipeline_schedule_id == self.schedule.id).all()
        run.refresh()
        return run

    def test_a_run_whose_start_met_a_lock_starts_on_a_later_pass(self):
        with patch.object(PipelineScheduler, 'start', side_effect=locked):
            schedule_all()
        self.assertEqual(self.the_run().status, PipelineRun.PipelineRunStatus.INITIAL)

        schedule_all()
        self.assertEqual(self.the_run().status, PipelineRun.PipelineRunStatus.RUNNING)

    def test_a_lock_that_lasts_fails_the_run_with_the_reason(self):
        with patch.object(PipelineScheduler, 'start', side_effect=locked):
            for _ in range(pipeline_scheduler_original.START_DATABASE_ERRORS):
                schedule_all()
        run = self.the_run()
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.FAILED)
        self.assertIn('database is locked', run.metrics['error']['message'])
