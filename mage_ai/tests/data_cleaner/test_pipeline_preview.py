"""
The preview of row suggestions: the rows each one removes, as running it on the whole
frame removes them, also when an outlier filter runs on its own column only.
"""
import copy

import numpy as np
import pandas as pd

from mage_ai.data_cleaner.data_cleaner import DataCleaner
from mage_ai.data_cleaner.pipelines.base import BasePipeline
from mage_ai.data_cleaner.transformer_actions.base import BaseAction
from mage_ai.shared.constants import SAMPLE_SIZE
from mage_ai.tests.base_test import TestCase


def removed_by_whole_frame(df, action):
    transformed = BaseAction(action['action_payload']).execute(df)
    removed = df.index.get_indexer(df.index.difference(transformed.index))
    return removed[np.where(removed <= SAMPLE_SIZE)].tolist()


class PreviewTest(TestCase):
    def test_removed_rows_are_those_of_the_whole_frame(self):
        rng = np.random.default_rng(5)
        rows = 400
        values = {}
        for name in ('amount', 'a', 'price', 'amount_2'):
            column = rng.normal(100, 10, rows)
            column[rng.choice(rows, 6, replace=False)] = 10_000
            values[name] = column
        values['label'] = rng.choice(['x', 'y'], rows)
        df = pd.DataFrame(values)

        analysis = DataCleaner().analyze(df)
        cleaned = analysis['cleaned_df']
        pipeline = BasePipeline()
        actions = pipeline.create_actions(
            cleaned, analysis['column_types'], analysis['statistics'])
        filters = [a for a in actions if a['action_payload']['axis'] == 'row']
        self.assertGreaterEqual(len(filters), 4)
        expected = [removed_by_whole_frame(cleaned, a) for a in filters]

        previewed = copy.deepcopy(actions)
        pipeline.create_preview_results(cleaned, previewed)
        previewed_filters = [a for a in previewed if a['action_payload']['axis'] == 'row']
        for action, rows_removed in zip(previewed_filters, expected):
            self.assertTrue(rows_removed)
            self.assertEqual(action['preview_results']['removed_row_indices'], rows_removed)
            # Each outlier filter reads its own column only.
            self.assertEqual(
                pipeline._BasePipeline__preview_frame(cleaned, action).columns.tolist(),
                action['action_payload']['action_arguments'],
            )

    def test_a_filter_comparing_with_another_column_runs_on_the_whole_frame(self):
        df = pd.DataFrame({'a': [1.0, 5.0, 3.0], 'b': [2.0, 2.0, 2.0]})
        action = dict(
            title='Remove outliers',
            action_payload=dict(
                action_type='filter', action_arguments=['a'], action_code='a <= b',
                axis='row', action_options={}, action_variables={}, outputs=[],
            ),
        )
        pipeline = BasePipeline()
        self.assertEqual(
            pipeline._BasePipeline__preview_frame(df, action).columns.tolist(), ['a', 'b'])
        pipeline.create_preview_results(df, [action])
        self.assertEqual(action['preview_results']['removed_row_indices'], [1, 2])
