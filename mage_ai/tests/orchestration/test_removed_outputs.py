"""
A block whose upstream block's outputs were removed after that block completed fails and
names it. It read an empty input, the same as from a block that returned None, and could
complete with wrong data (a retry after `mage storage clean`, executors without a shared
variables folder).
"""
import shutil
import textwrap
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    if kwargs.get('none'):
        return None
    return pd.DataFrame({'id': range(5)})
'''

COUNT = '''
import pandas as pd


@transformer
def count(frame, *args, **kwargs):
    rows = 0 if frame is None or isinstance(frame, list) else len(frame)
    return pd.DataFrame({'rows': [rows]})
'''


class RemovedOutputsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        load = Block.create(
            f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline,
        )
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        count = Block.create(
            f'{self.pipeline.uuid}_count', 'transformer', self.repo_path,
            pipeline=self.pipeline, upstream_block_uuids=[load.uuid],
        )
        Path(count.file_path).write_text(textwrap.dedent(COUNT))
        self.load_uuid, self.count_uuid = load.uuid, count.uuid
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)

    def run_pipeline(self, **variables) -> PipelineRun:
        run = trigger_pipeline(self.pipeline.uuid, variables=variables)
        return run_in_process(run, log=lambda _line: None)

    def block_run(self, run, block_uuid) -> BlockRun:
        return next(b for b in run.block_runs if b.block_uuid == block_uuid)

    def retry_count(self, run) -> BlockRun:
        """The count block run again in the same run, as a retry from the UI does."""
        self.block_run(run, self.count_uuid).update(status=BlockRun.BlockRunStatus.INITIAL)
        run.update(status=PipelineRun.PipelineRunStatus.RUNNING)
        run_in_process(run, log=lambda _line: None)
        return BlockRun.get_by_id(self.block_run(run, self.count_uuid).id)

    def counted(self, run) -> int:
        frame = self.pipeline.variable_manager.get_variable(
            self.pipeline.uuid, self.count_uuid, 'output_0', partition=run.execution_partition,
        )
        return int(frame['rows'][0])

    def remove_load_outputs(self, run):
        folder = Path(
            self.pipeline.variable_manager.pipeline_path(self.pipeline.uuid), '.variables',
            run.execution_partition, self.load_uuid,
        )
        self.assertTrue(folder.is_dir(), folder)
        shutil.rmtree(folder)

    def test_a_block_whose_upstream_outputs_were_removed_fails_and_names_them(self):
        run = self.run_pipeline()
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        self.assertEqual(self.counted(run), 5)

        self.remove_load_outputs(run)
        retried = self.retry_count(run)

        self.assertEqual(retried.status, BlockRun.BlockRunStatus.FAILED)
        message = (retried.metrics or {}).get('error', {}).get('message') or ''
        self.assertIn(self.load_uuid, message)
        self.assertIn('output_0', message)

    def test_a_block_after_one_that_returned_none_runs(self):
        run = self.run_pipeline(none=1)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)

        retried = self.retry_count(run)

        self.assertEqual(retried.status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(self.counted(run), 0)

    def test_outputs_still_there_are_read_on_a_retry(self):
        run = self.run_pipeline()

        retried = self.retry_count(run)

        self.assertEqual(retried.status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(self.counted(run), 5)
