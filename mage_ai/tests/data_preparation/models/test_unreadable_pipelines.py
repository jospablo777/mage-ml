"""
TD1: Pipeline.get_pipelines_by_block left out a pipeline whose metadata.yaml did not load,
without a word, so a rename or delete of a block it uses left it as it was.
"""
import contextlib
import io
import os

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase


class UnreadablePipelineTest(DBTestCase):
    def setUp(self):
        super().setUp()
        name = self._testMethodName
        self.block = Block.create(f'{name}_shared', 'data_loader', self.repo_path)
        self.pipelines = []
        for suffix in ('ok', 'broken', 'other'):
            pipeline = Pipeline.create(f'{name}_{suffix}', repo_path=self.repo_path)
            self.addCleanup(pipeline.delete)
            self.pipelines.append(pipeline)
        for pipeline in self.pipelines[:2]:
            pipeline.add_block(self.block)

    def break_pipeline(self, pipeline):
        path = os.path.join(pipeline.dir_path, 'metadata.yaml')
        with open(path, encoding='utf-8') as file:
            text = file.read()
        with open(path, 'w', encoding='utf-8') as file:
            file.write(text + '\nblocks: [unclosed\n')

    def test_a_pipeline_that_does_not_load_and_names_the_block_is_reported(self):
        ok, broken, other = self.pipelines
        self.break_pipeline(broken)
        self.break_pipeline(other)
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            found = Pipeline.get_pipelines_by_block(self.block, repo_path=self.repo_path)
        self.assertEqual([p.uuid for p in found], [ok.uuid])
        self.assertIn(f'Pipeline {broken.uuid} could not be read', printed.getvalue())
        self.assertIn(f'block {self.block.uuid} leaves it as it was', printed.getvalue())
        # A broken pipeline that does not use the block is not this change's concern.
        self.assertNotIn(other.uuid, printed.getvalue())
