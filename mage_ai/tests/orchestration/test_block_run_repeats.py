"""
A block run whose code ran again after an earlier attempt had finished it is named (rail
after L-278, where every block ran twice and every run still ended COMPLETED).
"""
import os

from mage_ai.cli.runs import describe_block_runs, show_text
from mage_ai.orchestration import attempt_fence, fusion, repeats
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import (
    create_pipeline_run_with_schedule,
    create_pipeline_with_blocks,
)


class BlockRunRepeatsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        repeats._marked.clear()
        pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=pipeline.uuid, status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id,
                                      block_uuid='block1')

    def attempt(self, finishes_its_code: bool) -> int:
        attempt = fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)
        with attempt_fence.holding(self.block_run.id, attempt):
            if finishes_its_code:
                # What a worker asks before it writes the block's outputs.
                attempt_fence.current_attempt(self.block_run.id, attempt)
        return attempt

    def metric(self):
        self.block_run.refresh()
        return (self.block_run.metrics or {}).get(repeats.METRIC)

    def crash_reset(self):
        # As the crash check does: back to INITIAL, nobody asked for it.
        self.block_run.update(status=BlockRun.BlockRunStatus.INITIAL)

    def test_code_that_runs_again_after_it_finished_is_named(self):
        first = self.attempt(finishes_its_code=True)
        self.crash_reset()
        with self.assertLogs(repeats.logger, 'WARNING') as logs:
            self.attempt(finishes_its_code=True)
        self.assertEqual(self.metric(), first)
        self.assertIn('may be repeated', '\n'.join(logs.output))
        (block,) = [b for b in describe_block_runs([self.block_run])]
        self.assertEqual(block['ran_again_after_attempt'], first)
        row = dict(id=1, pipeline='p', trigger=None, status='completed', execution_date='',
                   started_at='', completed_at='', duration_seconds=None)
        self.assertIn('ran again after attempt', show_text(row, [block]))

    def test_an_attempt_that_failed_before_finishing_is_no_repeat(self):
        self.attempt(finishes_its_code=False)
        self.crash_reset()
        self.attempt(finishes_its_code=True)
        self.assertIsNone(self.metric())

    def test_a_retry_a_person_asked_for_is_no_repeat(self):
        self.attempt(finishes_its_code=True)
        BlockRun.reset_for_retry([self.block_run.id])
        self.attempt(finishes_its_code=True)
        self.assertIsNone(self.metric())

    def test_the_mark_is_written_without_the_database(self):
        attempt = fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)
        with attempt_fence.holding(self.block_run.id, attempt):
            repeats.mark_finished(self.block_run.id, attempt)
        self.assertTrue(os.path.exists(repeats._path(self.block_run.id)))
        self.assertEqual(repeats.finished_before(self.block_run.id, attempt + 1), attempt)
