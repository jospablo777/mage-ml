"""
Approval steps: a triggered run waits before a block with configuration.approval until
someone approves it (the block runs) or rejects it (it fails, and the blocks after it do
not run); a timeout decides as on_timeout says. The decision is kept with who made
it, through the API and the CLI.
"""
import textwrap
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import approvals
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
@data_loader
def load(*args, **kwargs):
    return [1, 2, 3]
'''

WRITE = '''
from pathlib import Path


@data_exporter
def write(rows, *args, **kwargs):
    Path(kwargs['marker']).write_text(str(len(rows)))
'''

AFTER = '''
@custom
def after(*args, **kwargs):
    return 'after'
'''


def step(run, passes=8):
    """Schedules the run, running its jobs here, until nothing more can start."""
    from mage_ai.orchestration import pipeline_scheduler_original
    from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler

    job_manager = pipeline_scheduler_original.get_job_manager()
    pending = []

    def add_job(job_type, uid, target, *args, **kwargs):
        pending.append((target, args, kwargs))

    with patch.object(job_manager, 'add_job', side_effect=add_job), \
            patch.object(job_manager, 'has_block_run_job', return_value=False):
        for _ in range(passes):
            run.refresh()
            scheduler = PipelineScheduler(run)
            if run.status == PipelineRun.PipelineRunStatus.INITIAL:
                scheduler.start(should_schedule=False)
            scheduler.schedule()
            if not pending:
                run.refresh()
                if run.status not in (PipelineRun.PipelineRunStatus.INITIAL,
                                      PipelineRun.PipelineRunStatus.RUNNING):
                    break
                scheduler.schedule()
                if not pending:
                    break
            while pending:
                target, args, kwargs = pending.pop(0)
                target(*args, **kwargs)
    run.refresh()
    return {b.block_uuid.split('_')[-1]: b for b in run.block_runs}


class ApprovalStepTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        self.marker = Path(self.repo_path) / f'{self.pipeline.uuid}.marker'
        self.addCleanup(self.marker.unlink, missing_ok=True)

    def build(self, approval):
        load = self.add('load', 'data_loader', LOAD)
        write = self.add('write', 'data_exporter', WRITE, upstream=[load],
                         configuration=dict(approval=approval))
        self.add('after', 'custom', AFTER, upstream=[write])
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        return write.uuid

    def add(self, name, kind, code, upstream=(), configuration=None):
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', kind, self.repo_path, pipeline=self.pipeline,
            upstream_block_uuids=[b.uuid for b in upstream], configuration=configuration,
        )
        Path(block.file_path).write_text(textwrap.dedent(code))
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        return self.pipeline.get_block(block.uuid)

    def step(self, run, passes=8):
        return step(run, passes)

    def trigger(self):
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        return trigger_pipeline(self.pipeline.uuid, variables=dict(marker=str(self.marker)))

    def test_a_run_waits_until_someone_approves_the_block(self):
        self.build(dict(message='Write the rows?', timeout='1h'))
        run = self.trigger()
        runs = self.step(run)
        self.assertEqual(runs['load'].status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(runs['write'].status, BlockRun.BlockRunStatus.INITIAL)
        state = approvals.state(runs['write'])
        self.assertEqual((state['status'], state['message']), ('pending', 'Write the rows?'))
        self.assertFalse(self.marker.exists())
        self.assertEqual([b.id for b in approvals.pending(self.pipeline.uuid)],
                         [runs['write'].id])

        decided = approvals.decide(runs['write'], 'approve', 'ana@example.com', 'checked')
        self.assertEqual((decided['decided_by'], decided['comment']),
                         ('ana@example.com', 'checked'))
        runs = self.step(run)
        self.assertEqual(self.marker.read_text(), '3')
        self.assertEqual(runs['after'].status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        with self.assertRaisesRegex(approvals.ApprovalError, 'approved by ana@example.com'):
            approvals.decide(runs['write'], 'reject', 'bo')

    def test_a_decision_made_elsewhere_meanwhile_is_not_overwritten(self):
        """Another person, or the scheduler's timeout, decided after this copy was read:
        the decision reads the row again under its lock and refuses (I-905)."""
        import json

        from sqlalchemy import text

        from mage_ai.orchestration.db import db_connection

        self.build(dict(timeout='1h'))
        run = self.trigger()
        stale = self.step(run)['write']
        self.assertEqual(approvals.state(stale)['status'], 'pending')
        decided = dict(approvals.state(stale), status='approved', decided_by='ana')
        metrics = dict(stale.metrics or {}, approval=decided)
        # Written past this session, as another process writes it.
        db_connection.session.commit()
        with db_connection.session.get_bind().begin() as connection:
            connection.execute(text('UPDATE block_run SET metrics = :m WHERE id = :id'),
                               dict(m=json.dumps(metrics), id=stale.id))
        self.assertEqual(approvals.state(stale)['status'], 'pending', 'the copy is stale')
        with self.assertRaisesRegex(approvals.ApprovalError, 'approved by ana'):
            approvals.decide(stale, 'reject', 'bo')
        self.assertEqual(approvals.state(stale)['status'], 'approved')
        self.assertNotEqual(stale.status, BlockRun.BlockRunStatus.FAILED)

    def test_a_rejected_block_fails_and_the_blocks_after_it_do_not_run(self):
        self.build(dict(timeout='1h'))
        run = self.trigger()
        runs = self.step(run)
        approvals.decide(runs['write'], 'reject', 'bo', 'wrong prices')
        runs = self.step(run)
        self.assertEqual(runs['write'].status, BlockRun.BlockRunStatus.FAILED)
        self.assertEqual(runs['after'].status, BlockRun.BlockRunStatus.CANCELLED)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.FAILED)
        self.assertFalse(self.marker.exists())

    def test_a_timeout_decides_as_on_timeout_says(self):
        self.build(dict(timeout=0, on_timeout='approve'))
        run = self.trigger()
        self.step(run)
        runs = self.step(run)
        state = approvals.state(runs['write'])
        self.assertEqual((state['status'], state['decided_by']), ('approved', 'timeout'))
        self.assertEqual(self.marker.read_text(), '3')

    def test_settings_are_checked(self):
        class FakeBlock:
            uuid = 'b'

        for setting, message in (
            (dict(on_timeout='later'), 'reject or approve'),
            (dict(timeout='soon'), 'duration'),
            (dict(who='me'), 'takes message, timeout and on_timeout'),
        ):
            block = FakeBlock()
            block.configuration = dict(approval=setting)
            with self.assertRaisesRegex(approvals.ApprovalError, message):
                approvals.approval_of(block)

    def test_the_cli_lists_and_decides(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        self.build(dict(message='Write the rows?'))
        run = self.trigger()
        runs = self.step(run)
        cli = CliRunner()
        with patch('mage_ai.cli.quality._approvals_setup', return_value=self.repo_path):
            listed = cli.invoke(app, ['approvals', self.repo_path])
            self.assertIn(f'{runs["write"].id}: {self.pipeline.uuid}', listed.stdout)
            self.assertIn('Write the rows?', listed.stdout)
            decided = cli.invoke(app, ['approve', self.repo_path, str(runs['write'].id),
                                       '--reject', '--comment', 'not today'])
            self.assertEqual(decided.exit_code, 0, decided.stdout)
            self.assertIn('rejected', decided.stdout)
        runs['write'].refresh()
        self.assertEqual(approvals.state(runs['write'])['comment'], 'not today')

    def test_the_api_lists_and_decides(self):
        import asyncio

        from mage_ai.api.errors import ApiError
        from mage_ai.api.resources.BlockRunApprovalResource import (
            BlockRunApprovalResource,
        )

        self.build(dict(message='Write the rows?'))
        run = self.trigger()
        runs = self.step(run)
        listed = BlockRunApprovalResource.collection(
            dict(pipeline_uuid=[self.pipeline.uuid]), {}, None,
        )
        self.assertEqual([r.model['id'] for r in listed], [runs['write'].id])
        self.assertEqual(listed[0].model['message'], 'Write the rows?')
        member = BlockRunApprovalResource.member(runs['write'].id, None)
        asyncio.run(member.update(dict(decision='approve', comment='ok')))
        self.assertEqual(member.model['status'], 'approved')
        with self.assertRaises(ApiError):
            asyncio.run(member.update(dict(decision='reject')))
