"""
L-285: a project restored or moved to another path. Its triggers, secrets and jobs are kept
under its path, so at the new path it saw none of them: the triggers made in the app never
ran, triggers.yaml was made again under new ids (which ran the last times again), and a run
the backup held as running stayed so. The server re-points them at start when the project's
uuid says it moved.
"""
import os
import tempfile
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from mage_ai.data_preparation.models.triggers import (
    ScheduleInterval,
    ScheduleStatus,
    ScheduleType,
)
from mage_ai.orchestration.db import db_connection, project_location
from mage_ai.orchestration.db.models.schedules import (
    BlockRun,
    PipelineRun,
    PipelineSchedule,
    ProjectLocation,
)
from mage_ai.orchestration.db.models.secrets import Secret
from mage_ai.orchestration.pipeline_scheduler_original import sync_schedules
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


def gone_path() -> str:
    # Its own per test: the test database is shared.
    return f'/dev/shm/campaign-l285-gone/{uuid.uuid4().hex}/proj'


class ProjectMovedTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.uuid = uuid.uuid4().hex
        self.old = gone_path()
        self.pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        with open(os.path.join(self.pipeline.dir_path, 'triggers.yaml'), 'w') as file:
            file.write("triggers:\n- name: tick\n  schedule_type: time\n"
                       "  schedule_interval: '@hourly'\n  start_time: 2026-12-01 00:00:00\n"
                       "  status: active\n")
        self.tick = self.trigger('tick', self.old, ScheduleInterval.HOURLY)
        self.made_in_app = self.trigger('made_in_app', self.old, '*/2 * * * *')
        # Its own name per test: the test project's path is shared, and a secret under both
        # paths stops the move.
        self.secret = f'drill_secret_{self.uuid[:8]}'
        Secret.create(name=self.secret, value='encrypted', repo_name=self.old)
        self.run = PipelineRun.create(
            pipeline_schedule_id=self.tick.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 12, 20, 17, 0, tzinfo=timezone.utc),
            status=PipelineRun.PipelineRunStatus.COMPLETED,
        )
        db_connection.session.add(ProjectLocation(project_uuid=self.uuid, repo_path=self.old))
        db_connection.session.commit()

    def trigger(self, name, repo_path, interval):
        return PipelineSchedule.create(
            name=name, pipeline_uuid=self.pipeline.uuid, repo_path=repo_path,
            schedule_type=ScheduleType.TIME, schedule_interval=interval,
            start_time=datetime(2026, 12, 1), status=ScheduleStatus.ACTIVE,
        )

    def start(self):
        """What a server start does before its scheduler's first pass."""
        project_location.relocate_at_start(repo_path=self.repo_path, project_uuid=self.uuid)
        sync_schedules([self.pipeline.uuid])
        db_connection.session.expire_all()

    def mine(self):
        return {(s.name, s.id) for s in PipelineSchedule.repo_query.filter(
            PipelineSchedule.pipeline_uuid == self.pipeline.uuid,
        ).all()}

    def test_a_project_restored_at_another_path_keeps_its_triggers_secrets_and_runs(self):
        self.start()

        self.assertEqual(self.mine(), {('tick', self.tick.id),
                                       ('made_in_app', self.made_in_app.id)})
        ticks = PipelineSchedule.query.filter(
            PipelineSchedule.pipeline_uuid == self.pipeline.uuid,
            PipelineSchedule.name == 'tick',
        ).count()
        self.assertEqual(ticks, 1, 'triggers.yaml was made again under a new id')
        self.assertIn(self.secret, [s.name for s in Secret.repo_query.all()])
        self.assertEqual(
            [r.id for r in PipelineRun.query.filter(
                PipelineRun.pipeline_schedule_id.in_([i for _, i in self.mine()]),
            ).all()],
            [self.run.id],
        )
        location = ProjectLocation.query.filter(ProjectLocation.project_uuid == self.uuid).one()
        self.assertEqual(location.repo_path, os.path.realpath(self.repo_path))

    def test_a_copy_whose_old_folder_still_holds_the_project_moves_nothing(self):
        old = tempfile.mkdtemp()
        with open(os.path.join(old, 'metadata.yaml'), 'w') as file:
            file.write(f'project_uuid: {self.uuid}\n')
        for trigger in (self.tick, self.made_in_app):
            trigger.update(repo_path=old)
        Secret.query.filter(Secret.repo_name == self.old).update({Secret.repo_name: old})
        ProjectLocation.query.filter(ProjectLocation.project_uuid == self.uuid).update(
            {ProjectLocation.repo_path: old},
        )
        db_connection.session.commit()

        with self.assertLogs(project_location.logger, level='WARNING') as logs:
            moved = project_location.relocate_at_start(repo_path=self.repo_path,
                                                       project_uuid=self.uuid)

        self.assertIsNone(moved)
        self.assertIn('mage db repoint', logs.output[0])
        db_connection.session.expire_all()
        self.assertEqual({t.repo_path for t in PipelineSchedule.query.filter(
            PipelineSchedule.id.in_([self.tick.id, self.made_in_app.id]),
        ).all()}, {old})

    def test_a_run_running_in_the_backup_is_found_by_the_crash_check(self):
        from mage_ai.orchestration.job_manager import get_job_manager
        from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler

        running = PipelineRun.create(
            pipeline_schedule_id=self.tick.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 12, 20, 18, 0, tzinfo=timezone.utc),
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        running.create_block_runs()
        for block_run in running.block_runs:
            block_run.update(status=BlockRun.BlockRunStatus.RUNNING)

        self.start()

        active = PipelineRun.active_runs_for_pipelines(pipeline_uuids=[self.pipeline.uuid])
        self.assertIn(running.id, [r.id for r in active])
        with patch.object(get_job_manager(), 'has_block_run_job', return_value=False):
            crashed = PipelineScheduler(running)._PipelineScheduler__fetch_crashed_block_runs()
        self.assertTrue(crashed, 'the crash check did not take the run the backup held')

    def test_a_database_with_no_record_only_warns(self):
        ProjectLocation.query.filter(ProjectLocation.project_uuid == self.uuid).delete()
        db_connection.session.commit()

        with self.assertLogs(project_location.logger, level='WARNING') as logs:
            self.assertIsNone(project_location.relocate_at_start(
                repo_path=self.repo_path, project_uuid=self.uuid))

        self.assertIn(self.old, logs.output[0])
        self.assertIn('mage db repoint', logs.output[0])
        tick = db_connection.session.get(PipelineSchedule, self.tick.id)
        self.assertEqual(tick.repo_path, self.old)

    def test_a_web_server_at_a_new_path_moves_nothing_and_warns(self):
        with self.assertLogs(project_location.logger, level='WARNING') as logs:
            self.assertIsNone(project_location.relocate_at_start(
                repo_path=self.repo_path, project_uuid=self.uuid, move=False))

        self.assertIn('does not run the scheduler', logs.output[0])
        self.assertIn('mage db repoint', logs.output[0])
        db_connection.session.expire_all()
        self.assertEqual(db_connection.session.get(PipelineSchedule, self.tick.id).repo_path,
                         self.old)
        location = ProjectLocation.query.filter(ProjectLocation.project_uuid == self.uuid).one()
        self.assertEqual(location.repo_path, self.old)

    def lease_elsewhere(self, alive: bool):
        """A lease row of a scheduler on another host; alive bumps it while it is watched."""
        from mage_ai.orchestration import scheduler_lease
        from mage_ai.orchestration.db.models.schedules import SchedulerLease

        row = SchedulerLease(project=scheduler_lease.project_key(),
                             holder='another-host:4242:abcd1234', version=1)
        db_connection.session.add(row)
        db_connection.session.commit()
        self.addCleanup(lambda: (SchedulerLease.query.filter(
            SchedulerLease.holder == 'another-host:4242:abcd1234').delete(),
            db_connection.session.commit()))

        def wait(seconds):
            if alive:
                SchedulerLease.query.filter(SchedulerLease.id == row.id).update(
                    {SchedulerLease.version: SchedulerLease.version + 1})
                db_connection.session.commit()

        return patch.object(scheduler_lease.time, 'sleep', side_effect=wait)

    def test_a_live_scheduler_elsewhere_keeps_the_rows_where_they_are(self):
        """Two instances at different mount paths re-pointed the rows to each in turn."""
        with self.lease_elsewhere(alive=True), \
                self.assertLogs(project_location.logger, level='WARNING') as logs:
            self.assertIsNone(project_location.relocate_at_start(
                repo_path=self.repo_path, project_uuid=self.uuid))

        errors = [line for line in logs.output if line.startswith('ERROR')]
        self.assertTrue(errors, logs.output)
        self.assertIn('another-host:4242:abcd1234', errors[0])
        self.assertIn('the same path', errors[0])
        db_connection.session.expire_all()
        self.assertEqual(db_connection.session.get(PipelineSchedule, self.tick.id).repo_path,
                         self.old)

    def test_a_stale_lease_from_the_backup_does_not_stop_the_move(self):
        with self.lease_elsewhere(alive=False), \
                self.assertLogs(project_location.logger, level='WARNING') as logs:
            moved = project_location.relocate_at_start(repo_path=self.repo_path,
                                                       project_uuid=self.uuid)

        self.assertIsNotNone(moved)
        self.assertIn('waiting', logs.output[0])
        self.assertEqual(self.mine(), {('tick', self.tick.id),
                                       ('made_in_app', self.made_in_app.id)})


class RepointClashTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.old = gone_path()
        self.pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)

    def trigger(self, repo_path):
        return PipelineSchedule.create(
            name='tick', pipeline_uuid=self.pipeline.uuid, repo_path=repo_path,
            schedule_type=ScheduleType.TIME, schedule_interval=ScheduleInterval.HOURLY,
            start_time=datetime(2026, 12, 1), status=ScheduleStatus.ACTIVE,
        )

    def test_a_trigger_made_again_here_without_runs_gives_way_to_the_old_one(self):
        old = self.trigger(self.old)
        again = self.trigger(self.repo_path)

        moved = project_location.repoint(self.old, self.repo_path)

        db_connection.session.expire_all()
        self.assertIsNone(db_connection.session.get(PipelineSchedule, again.id))
        kept = db_connection.session.get(PipelineSchedule, old.id)
        self.assertEqual(kept.repo_path, self.repo_path)
        self.assertEqual(len(moved.duplicates_removed), 1)

    def test_a_trigger_made_again_here_with_runs_stops_the_move(self):
        old = self.trigger(self.old)
        again = self.trigger(self.repo_path)
        PipelineRun.create(pipeline_schedule_id=again.id, pipeline_uuid=self.pipeline.uuid,
                           execution_date=datetime.now(timezone.utc) - timedelta(hours=1))

        with self.assertRaises(project_location.RepointError) as raised:
            project_location.repoint(self.old, self.repo_path)

        self.assertIn(f'id {again.id}', raised.exception.problems[0])
        db_connection.session.expire_all()
        self.assertEqual(db_connection.session.get(PipelineSchedule, old.id).repo_path, self.old)

    def test_a_dry_run_counts_and_changes_nothing(self):
        old = self.trigger(self.old)
        Secret.create(name='a', value='v', repo_name=self.old)

        moved = project_location.repoint(self.old, self.repo_path, dry_run=True)

        self.assertEqual((moved.triggers, moved.secrets), (1, 1))
        db_connection.session.expire_all()
        self.assertEqual(db_connection.session.get(PipelineSchedule, old.id).repo_path, self.old)
