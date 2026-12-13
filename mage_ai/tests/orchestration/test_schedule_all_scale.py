"""
A scheduler pass that starts many runs at once grows with the runs, not with their square.
Each commit expires every object in the session, and the pass held all its active schedules:
1,000 due triggers made 8,000 commits expire 1,000 schedules each, 10 million expirations
and 20 of the pass's 51 s (Linux campaign, L-073).
"""
from datetime import datetime
from unittest.mock import patch

from sqlalchemy.orm import Session
from sqlalchemy.orm import state as orm_state

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleStatus, ScheduleType
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.tests.base_test import DBTestCase


class StubJobs:
    def __getattr__(self, name):
        return lambda *args, **kwargs: False


class ScheduleAllScaleTest(DBTestCase):
    def expirations(self, count: int) -> int:
        for i in range(count):
            pipeline = Pipeline.create(f'scale_{count}_{i}', repo_path=self.repo_path)
            block = Block.create(f'scale_{count}_{i}_load', 'data_loader', self.repo_path,
                                 language='python')
            pipeline.add_block(block)
            PipelineSchedule.create(
                name=f'scale_{count}_{i}',
                pipeline_uuid=pipeline.uuid,
                schedule_type=ScheduleType.TIME,
                schedule_interval='@hourly',
                start_time=datetime(2026, 1, 1),
                status=ScheduleStatus.ACTIVE,
            )
        calls = [0]
        commits = [0]
        expire = orm_state.InstanceState._expire
        commit = Session.commit

        def counted(state, *args, **kwargs):
            calls[0] += 1
            return expire(state, *args, **kwargs)

        def counted_commit(session, *args, **kwargs):
            commits[0] += 1
            return commit(session, *args, **kwargs)

        from mage_ai.orchestration.pipeline_scheduler import schedule_all

        with patch('mage_ai.orchestration.job_manager.job_manager', StubJobs()), \
                patch.object(orm_state.InstanceState, '_expire', counted), \
                patch.object(Session, 'commit', counted_commit):
            schedule_all()
        runs = PipelineRun.query.filter(PipelineRun.pipeline_uuid.like(f'scale_{count}_%')).count()
        self.assertEqual(runs, count)
        return calls[0] / commits[0]

    def test_a_commit_of_the_pass_expires_a_few_objects_whatever_its_size(self):
        # Before: each commit expired every schedule and active run the pass held, about
        # as many as the triggers due.
        per_commit = self.expirations(60)
        self.assertLess(per_commit, 10, per_commit)
