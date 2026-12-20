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
from sqlalchemy import event

from mage_ai.orchestration import pipeline_scheduler_original
from mage_ai.orchestration.db import db_connection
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

    def test_a_started_run_is_not_loaded_again_after_its_start(self):
        """The pass forgot a started run's failed starts by its id after start(), whose
        commit had expired the run: one more SELECT of the run for each run started
        (7,210 statements for 200 runs, 7,010 before L-225)."""
        started, loaded_again = [], []

        def start(scheduler):
            db_connection.session.commit()  # as start() commits: the run is expired
            started.append(scheduler.pipeline_run)
            return True

        def refreshed(target, context, attributes):
            if any(target is run for run in started):
                loaded_again.append(target)

        event.listen(PipelineRun, 'refresh', refreshed)
        self.addCleanup(event.remove, PipelineRun, 'refresh', refreshed)
        with patch.object(PipelineScheduler, 'start', autospec=True, side_effect=start):
            schedule_all()
        self.assertEqual(len(started), 1)
        self.assertEqual(loaded_again, [])


def mysql_error(errno, message):
    """As mysql-connector-python (mage-ml[mysql]) raises it and SQLAlchemy wraps it."""
    from mysql.connector import errors

    original = errors.get_mysql_exception(errno, message)
    return sqlalchemy.exc.DBAPIError.instance('UPDATE pipeline_run', {}, original,
                                              errors.Error)


class RunStartOnMySQLTest(RunStartThroughLocksTest):
    """
    With mage-ml[mysql]'s driver a dropped connection is a DatabaseError, not an
    OperationalError: the run start failed the run for good (L-291).
    """

    def test_a_run_whose_start_lost_the_mysql_connection_starts_on_a_later_pass(self):
        error = mysql_error(2003, "Can't connect to MySQL server on 'db:3306' (111)")
        with patch.object(PipelineScheduler, 'start', side_effect=error):
            schedule_all()
        self.assertEqual(self.the_run().status, PipelineRun.PipelineRunStatus.INITIAL)

        schedule_all()
        self.assertEqual(self.the_run().status, PipelineRun.PipelineRunStatus.RUNNING)

    def test_a_mysql_error_waiting_cannot_fix_fails_the_run_at_once(self):
        error = mysql_error(1054, "Unknown column 'attempt' in 'field list'")
        with patch.object(PipelineScheduler, 'start', side_effect=error):
            schedule_all()
        self.assertEqual(self.the_run().status, PipelineRun.PipelineRunStatus.FAILED)
