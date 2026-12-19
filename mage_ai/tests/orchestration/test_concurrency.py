from dataclasses import dataclass

from mage_ai.orchestration.concurrency import ConcurrencyConfig
from mage_ai.tests.base_test import TestCase


class ConcurrencyConfigTests(TestCase):
    def test_load_ignores_unknown_keys(self):
        config = ConcurrencyConfig.load(
            config=dict(
                pipeline_run_limit=2,
                pipeline_run_priority=1,
            ),
        )

        self.assertEqual(2, config.pipeline_run_limit)
        self.assertFalse(hasattr(config, 'pipeline_run_priority'))

    def test_load_preserves_fields_from_subclasses(self):
        @dataclass
        class ExtendedConcurrencyConfig(ConcurrencyConfig):
            pipeline_run_priority: int = None

        config = ExtendedConcurrencyConfig.load(
            config=dict(
                pipeline_run_limit=2,
                pipeline_run_priority=1,
            ),
        )

        self.assertEqual(2, config.pipeline_run_limit)
        self.assertEqual(1, config.pipeline_run_priority)

    def test_limits_are_read_as_whole_numbers_and_checked(self):
        """L-268: a limit written as text ("2") raised TypeError where the scheduler counts
        runs; "SKIP" in capitals was not skip."""
        from mage_ai.orchestration.concurrency import ConcurrencyError

        config = ConcurrencyConfig.load(config=dict(
            pipeline_run_limit_all_triggers='2', block_run_limit=3.0,
            on_pipeline_run_limit_reached=' SKIP ', pipeline_run_limit=''))
        self.assertEqual((config.pipeline_run_limit_all_triggers, config.block_run_limit,
                          config.on_pipeline_run_limit_reached),
                         (2, 3, 'skip'))
        for bad, words in ((dict(pipeline_run_limit='two'), "not 'two'"),
                           (dict(block_run_limit=-1), 'not -1'),
                           (dict(on_pipeline_run_limit_reached='queue'), "not 'queue'")):
            with self.assertRaises(ConcurrencyError) as caught:
                ConcurrencyConfig.load(config=bad)
            self.assertIn(words, str(caught.exception))
