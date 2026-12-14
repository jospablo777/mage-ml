"""
A data integration pipeline runs one run at a time. Its runs share the source's batch files
and bookmarks: two runs of 200,000 rows started together on a server left 1,999 rows in
neither run, both completed.
"""
from types import SimpleNamespace

from mage_ai.data_preparation.models.constants import PipelineType
from mage_ai.orchestration.concurrency import ConcurrencyConfig
from mage_ai.orchestration.pipeline_scheduler_original import pipeline_run_limit
from mage_ai.tests.base_test import TestCase


def limit(pipeline_type, **config):
    return pipeline_run_limit(
        SimpleNamespace(type=pipeline_type), ConcurrencyConfig.load(config=config),
    )


class PipelineRunLimitTest(TestCase):
    def test_an_integration_pipeline_runs_one_run_at_a_time(self):
        self.assertEqual(limit(PipelineType.INTEGRATION), 1)
        self.assertEqual(limit(PipelineType.INTEGRATION, pipeline_run_limit_all_triggers=3), 1)
        self.assertEqual(limit(PipelineType.INTEGRATION, pipeline_run_limit_all_triggers=0), 0)

    def test_other_pipelines_keep_their_limit(self):
        self.assertIsNone(limit(PipelineType.PYTHON))
        self.assertEqual(limit(PipelineType.PYTHON, pipeline_run_limit_all_triggers=3), 3)
