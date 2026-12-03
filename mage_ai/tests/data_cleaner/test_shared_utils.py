import os
import tempfile

import numpy as np
import pandas as pd

from mage_ai.data_cleaner.column_types.constants import ColumnType
from mage_ai.data_cleaner.shared.utils import clean_series, parse_list
from mage_ai.tests.base_test import TestCase


class ParseListTest(TestCase):
    def test_literals_are_parsed(self):
        self.assertEqual(list(parse_list('[1, 2.5, "a", True, None]')),
                         [1, 2.5, 'a', True, None])
        self.assertTrue(np.isnan(parse_list('[nan]')[0]))
        self.assertEqual(list(parse_list('[name]')), [None])

    def test_text_in_the_data_never_runs_as_code(self):
        folder = tempfile.mkdtemp()
        marker = os.path.join(folder, 'ran')
        value = f"[__import__('pathlib').Path('{marker}').touch()]"

        cleaned = clean_series(pd.Series([value, '[1]']), ColumnType.LIST, dropna=False)

        self.assertFalse(os.path.exists(marker))
        self.assertEqual(list(cleaned.iloc[0]), [None])
        self.assertEqual(list(cleaned.iloc[1]), [1])


class CleanNumbersTest(TestCase):
    def clean(self, values, column_type=ColumnType.NUMBER_WITH_DECIMALS, dtype='str'):
        series = pd.Series(values, dtype=dtype)
        return list(clean_series(series, column_type, dropna=False))

    def test_currency_and_percent_in_one_column_convert(self):
        # I-678: the percent sign stayed when a currency symbol was there, and the cast
        # failed, which dropped the whole output analysis.
        for dtype in ('str', object):
            self.assertEqual(self.clean(['$2,000.25', '50%', '3'], dtype=dtype),
                             [2000.25, 0.5, 3.0])

    def test_only_values_with_a_percent_sign_are_divided(self):
        self.assertEqual(self.clean(['50%', '3']), [0.5, 3.0])
        self.assertEqual(self.clean(['50%', '25 %'], ColumnType.NUMBER), [0.5, 0.25])
        self.assertEqual(self.clean(['€5', '1,000']), [5.0, 1000.0])
        cleaned = self.clean(['10%', None, '7'], dtype=object)
        self.assertEqual(cleaned[0], 0.1)
        self.assertTrue(np.isnan(cleaned[1]))
        self.assertEqual(cleaned[2], 7.0)
