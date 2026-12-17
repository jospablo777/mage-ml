"""
A pipeline run's block runs are created together, in one transaction: a process that died
midway left a run with some of them, and the next pass, seeing block runs, started it
without the rest (SCHEDULER_RUST.md 7c). A new run is written with its block runs in that
transaction: the scheduler read a run the API had just written, before its block runs, and
made a second set; both ran, and the exporter wrote its rows four times (L-215).
"""
from unittest.mock import patch

from sqlalchemy import create_engine, event, text
from sqlalchemy.pool import NullPool

from mage_ai.orchestration.db import db_connection, engine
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

    def test_another_process_sees_a_new_run_only_with_its_block_runs(self):
        # What the scheduler process reads while the API creates a run: a run without
        # block runs is one it starts by creating them.
        seen = []
        real_save = BlockRun.save
        # A connection of its own: the pool can hand this thread the session's connection.
        other_engine = create_engine(engine.url, poolclass=NullPool)
        self.addCleanup(other_engine.dispose)

        def runs_without_block_runs():
            with other_engine.connect() as other:
                return other.execute(text(
                    'SELECT count(*) FROM pipeline_run WHERE pipeline_uuid = :uuid AND id NOT '
                    'IN (SELECT pipeline_run_id FROM block_run)'
                ), dict(uuid='block_run_creation')).scalar()

        def save_and_look(block_run, commit=True):
            seen.append(runs_without_block_runs())
            return real_save(block_run, commit=commit)

        before = runs_without_block_runs()
        with patch.object(BlockRun, 'save', save_and_look):
            run = PipelineRun.create(pipeline_uuid='block_run_creation')

        self.assertEqual(set(seen), {before})
        self.assertEqual(len(self.block_runs(run)), 4)

    def test_a_run_whose_block_runs_fail_is_kept_without_them(self):
        # As before: the scheduler fails it with the error when it starts it.
        def fail(block_run, commit=True):
            raise RuntimeError('no block runs')

        with patch.object(BlockRun, 'save', fail):
            with self.assertRaises(RuntimeError):
                PipelineRun.create(pipeline_uuid='block_run_creation', variables=dict(k='kept'))

        kept = PipelineRun.query.filter(
            PipelineRun.pipeline_uuid == 'block_run_creation',
        ).order_by(PipelineRun.id.desc()).first()
        self.assertEqual(kept.variables, dict(k='kept'))
        self.assertEqual(self.block_runs(kept), [])
