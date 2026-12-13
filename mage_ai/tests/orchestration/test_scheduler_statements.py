"""
A scheduler pass on PostgreSQL made about 45 statements a run, two thirds of them reloads:
each commit expired every loaded object, and the next attribute read loaded it again, a
round trip each. Within a run's start and each tick, commits now keep what is loaded
(commits_keep_loaded_state); what another process may change is read when it is needed,
and leaving the scope expires everything, as a commit did.
"""
from unittest.mock import MagicMock, patch

from sqlalchemy import event

from mage_ai.orchestration.db import commits_keep_loaded_state, db_connection
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.orchestration.pipeline_scheduler_original import PipelineScheduler
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import (
    create_pipeline_run_with_schedule,
    create_pipeline_with_blocks,
)


class StatementCounter:
    def __init__(self):
        self.statements = []

    def __enter__(self):
        self.engine = db_connection.session.get_bind()
        event.listen(self.engine, 'before_cursor_execute', self.count)
        return self

    def __exit__(self, *args):
        event.remove(self.engine, 'before_cursor_execute', self.count)

    def count(self, _connection, _cursor, statement, *_):
        self.statements.append(statement)

    def selects(self, table):
        return [s for s in self.statements
                if s.lstrip().upper().startswith('SELECT') and f'FROM {table}' in s]


class CommitsKeepLoadedStateTest(DBTestCase):
    def setUp(self):
        super().setUp()
        create_pipeline_with_blocks('scope_pipeline', self.repo_path)
        self.run = create_pipeline_run_with_schedule(pipeline_uuid='scope_pipeline')
        self.assertIsNotNone(self.run.status)  # loaded

    def test_a_commit_inside_keeps_the_loaded_objects(self):
        with commits_keep_loaded_state(), StatementCounter() as counter:
            self.run.update(status=PipelineRun.PipelineRunStatus.RUNNING)
            self.assertEqual(self.run.status, PipelineRun.PipelineRunStatus.RUNNING)
            self.assertIsNotNone(self.run.created_at)
        self.assertEqual(counter.selects('pipeline_run'), [])

    def test_leaving_expires_every_object_as_a_commit_did(self):
        with commits_keep_loaded_state():
            self.run.update(status=PipelineRun.PipelineRunStatus.RUNNING)
        # Another process changes the run: read again after the scope.
        db_connection.session.execute(
            PipelineRun.__table__.update().where(PipelineRun.id == self.run.id).values(
                status=PipelineRun.PipelineRunStatus.CANCELLED,
            ),
        )
        db_connection.session.commit()
        self.assertEqual(self.run.status, PipelineRun.PipelineRunStatus.CANCELLED)

    def test_nested_scopes_act_as_one(self):
        with commits_keep_loaded_state():
            with commits_keep_loaded_state():
                self.run.update(status=PipelineRun.PipelineRunStatus.RUNNING)
            with StatementCounter() as counter:
                self.assertEqual(self.run.status, PipelineRun.PipelineRunStatus.RUNNING)
            self.assertEqual(counter.selects('pipeline_run'), [])
        self.assertTrue(db_connection.session().expire_on_commit)


class SchedulerStatementsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        create_pipeline_with_blocks('statements_pipeline', self.repo_path)

    @patch('mage_ai.orchestration.pipeline_scheduler_original.get_job_manager')
    def test_starting_a_run_reads_what_it_loaded_once(self, get_job_manager):
        get_job_manager.return_value = MagicMock(
            has_pipeline_run_job=MagicMock(return_value=False),
            has_block_run_job=MagicMock(return_value=False),
        )
        run = create_pipeline_run_with_schedule(pipeline_uuid='statements_pipeline')
        db_connection.session.expire_all()
        with StatementCounter() as counter:
            self.assertTrue(PipelineScheduler(pipeline_run=run).start())
        # Measured: 19 statements before (the run read 5 times, its block runs 7, its
        # trigger 3: each commit expired them), 12 after (2, 5 and 1).
        self.assertLessEqual(len(counter.statements), 14, '\n'.join(counter.statements))
        queued = [b for b in run.block_runs if b.status == BlockRun.BlockRunStatus.QUEUED]
        self.assertEqual(len(queued), 1)
