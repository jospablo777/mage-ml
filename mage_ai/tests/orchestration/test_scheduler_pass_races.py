"""
A scheduler pass while pipelines are deleted or broken (write soak on PostgreSQL,
2026-12-07): each pipeline is loaded on its own, so one that is gone or broken is left out
and the others' partitions are still queued.
"""
import os
from unittest.mock import patch

from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import pipeline_scheduler_original as scheduler
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class LoadedPipelinesTest(DBTestCase):
    def test_a_deleted_or_broken_pipeline_is_left_out_and_the_rest_loaded(self):
        create_pipeline_with_blocks('race kept', self.repo_path)
        broken = create_pipeline_with_blocks('race broken', self.repo_path)
        with open(os.path.join(broken.dir_path, 'metadata.yaml'), 'w') as file:
            file.write('blocks: [unclosed\n')
        real_get = Pipeline.get

        def get(uuid, *args, **kwargs):
            if uuid == 'race_deleted':
                # Listed, then deleted before it was read.
                raise Exception('Invalid pipeline config: None')
            return real_get(uuid, *args, **kwargs)

        with patch.object(Pipeline, 'get', side_effect=get), \
                self.assertLogs(scheduler.logger, level='WARNING') as logs:
            loaded = scheduler._loaded_pipelines(['race_deleted', 'race_broken', 'race_kept'])
        self.assertEqual([p.uuid for p in loaded], ['race_kept'])
        # The broken one is named; the deleted one is not worth a warning.
        self.assertTrue(any('race_broken' in line for line in logs.output), logs.output)
        self.assertFalse(any('race_deleted' in line for line in logs.output), logs.output)
