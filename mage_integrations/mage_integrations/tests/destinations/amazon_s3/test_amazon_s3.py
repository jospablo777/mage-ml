import unittest

import pandas as pd

from mage_integrations.destinations.amazon_s3 import datetime_column


class DatetimeColumnTests(unittest.TestCase):
    """I-689."""

    def test_offsets_become_utc(self):
        column = datetime_column(pd.Series(
            ['2026-03-08T01:00:00-05:00', '2026-03-08T03:00:00-04:00', None]), 'at')
        self.assertEqual(str(column.dt.tz), 'UTC')
        self.assertEqual([str(v) for v in column.iloc[:2]],
                         ['2026-03-08 06:00:00+00:00', '2026-03-08 07:00:00+00:00'])
        self.assertTrue(pd.isna(column.iloc[2]))

    def test_one_offset_is_utc_too(self):
        column = datetime_column(pd.Series(['2026-01-01T02:00:00+02:00']), 'at')
        self.assertEqual(str(column.dt.tz), 'UTC')
        self.assertEqual(str(column.iloc[0]), '2026-01-01 00:00:00+00:00')

    def test_naive_values_stay_naive(self):
        column = datetime_column(pd.Series(['2026-01-01', '2026-01-01 05:06:07.5']), 'at')
        self.assertIsNone(column.dt.tz)
        self.assertEqual(str(column.iloc[1]), '2026-01-01 05:06:07.500000')

    def test_naive_with_aware_values_are_utc(self):
        column = datetime_column(pd.Series(['2026-01-01T00:00:00', '2026-01-01T00:00:00Z']), 'at')
        self.assertEqual(str(column.dt.tz), 'UTC')

    def test_text_that_is_not_iso_8601_fails_naming_the_column(self):
        with self.assertRaisesRegex(ValueError, '^Column at: .*01/02/2026'):
            datetime_column(pd.Series(['01/02/2026']), 'at')

    def test_numbers_fail_naming_the_column(self):
        with self.assertRaisesRegex(ValueError, '^Column at: 5 is not ISO 8601 text'):
            datetime_column(pd.Series([5, None], dtype=object), 'at')
