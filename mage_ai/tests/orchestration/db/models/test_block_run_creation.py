"""
A pipeline run's block runs are created together, in one transaction: a process that died
midway left a run with some of them, and the next pass, seeing block runs, started it
without the rest (SCHEDULER_RUST.md 7c).
"""
from unittest.mock import patch

from sqlalchemy import event

from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class BlockRunCreationTests(DBTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        create_pipeline_with_blocks('block run creation', cls.repo_path)

    def new_run(self) -> PipelineRun:
        return PipelineRun.create(
            create_block_runs=False, pipeline_uuid='block_run_creation',
        )

    def block_runs(self, run):
        return BlockRun.query.filter(BlockRun.pipeline_run_id == run.id).all()

    def test_every_block_run_is_written_in_one_commit(self):
        run = self.new_run()
        commits = []
        session = db_connection.session()
        listener = lambda *_: commits.append(1)  # noqa: E731
        event.listen(session, 'after_commit', listener)
        try:
            created = run.create_block_runs()
        finally:
            event.remove(session, 'after_commit', listener)
        self.assertEqual(len(commits), 1)
        self.assertEqual(
            sorted(b.block_uuid for b in created),
            ['block1', 'block2', 'block3', 'block4'],
        )
        self.assertEqual(len(self.block_runs(run)), 4)
        self.assertTrue(all(b.id for b in created))

    def test_a_failure_midway_leaves_none(self):
        run = self.new_run()
        saves = []
        real_save = BlockRun.save

        def failing_third(block_run, commit=True):
            saves.append(block_run.block_uuid)
            if len(saves) == 3:
                raise RuntimeError('the process died here')
            return real_save(block_run, commit=commit)

        with patch.object(BlockRun, 'save', failing_third):
            with self.assertRaises(RuntimeError):
                run.create_block_runs()
        self.assertEqual(self.block_runs(run), [])
        # The next start creates them all.
        self.assertEqual(len(run.create_block_runs()), 4)
