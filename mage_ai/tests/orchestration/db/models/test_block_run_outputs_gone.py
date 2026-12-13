"""
The outputs of a block run whose block is no longer in its pipeline (deleted or renamed after
the run) say so. BlockRun.get_outputs called a method of the missing block, and the run's
outputs view answered 500: "'NoneType' object has no attribute 'get_outputs'" (Linux campaign).
"""
from mage_ai.orchestration.db.models.schedules import BlockRun
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import (
    create_pipeline_run_with_schedule,
    create_pipeline_with_blocks,
)


class BlockRunOutputsGoneTest(DBTestCase):
    def test_a_block_no_longer_in_the_pipeline_is_named(self):
        pipeline = create_pipeline_with_blocks('outputs gone', self.repo_path)
        pipeline_run = create_pipeline_run_with_schedule(pipeline_uuid=pipeline.uuid)
        block_run = BlockRun.create(pipeline_run_id=pipeline_run.id, block_uuid='renamed_away')

        outputs = block_run.get_outputs(sample_count=5)

        self.assertEqual(len(outputs), 1)
        self.assertIn('renamed_away', outputs[0]['text_data'])
        self.assertIn('no longer in pipeline', outputs[0]['text_data'])
