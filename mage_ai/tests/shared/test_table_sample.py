"""shared/table_sample.py: a sample's rows as JSON values, whatever pandas cannot write."""
import unittest

import pandas as pd

from mage_ai.shared.table_sample import sample_rows


class Unwritable:
    def __str__(self):
        return 'unwritable thing'


class SampleRowsTest(unittest.TestCase):
    def test_a_writable_frame_is_written_as_pandas_writes_it(self):
        frame = pd.DataFrame({'a': [1, None], 'b': ['x', 'y'],
                              'when': pd.to_datetime(['2026-01-02', None])})
        self.assertEqual(sample_rows(frame), [[1.0, 'x', '2026-01-02T00:00:00.000000'],
                                              [None, 'y', None]])

    def test_a_period_column_is_its_text_and_the_others_unchanged(self):
        frame = pd.DataFrame({'p': pd.Series(pd.period_range('2026-01', periods=2, freq='M')),
                              'n': [1, 2]})
        frame.loc[1, 'p'] = pd.NaT
        self.assertEqual(sample_rows(frame), [['2026-01', 1], [None, 2]])

    def test_repeated_column_names_and_objects_no_writer_knows(self):
        frame = pd.DataFrame([[Unwritable(), pd.Period('2026-03', 'M')]], columns=['x', 'x'])
        rows = sample_rows(frame)
        self.assertEqual(rows[0][1], '2026-03')
        self.assertIn(rows[0][0], ('unwritable thing', {}))


if __name__ == '__main__':
    unittest.main()


class BrowserExactTest(unittest.TestCase):
    """The browser reads JSON numbers as doubles; values it would round go as text."""

    def test_big_integers_and_decimals_are_text_small_numbers_stay(self):
        from decimal import Decimal

        from mage_ai.shared.table_sample import MAX_SAFE_INTEGER, browser_exact

        self.assertEqual(browser_exact(MAX_SAFE_INTEGER), MAX_SAFE_INTEGER)
        self.assertEqual(browser_exact(-MAX_SAFE_INTEGER), -MAX_SAFE_INTEGER)
        self.assertEqual(browser_exact(MAX_SAFE_INTEGER + 2), '9007199254740993')
        self.assertEqual(browser_exact(2**127 - 1), str(2**127 - 1))
        self.assertEqual(browser_exact(Decimal('12345678901234567890.123456789')),
                         '12345678901234567890.123456789')
        self.assertEqual(browser_exact([1.5, True, None, 'x']), [1.5, True, None, 'x'])
        self.assertEqual(browser_exact({'a': [2**60], 'b': {'c': Decimal('1.10')}}),
                         {'a': [str(2**60)], 'b': {'c': '1.10'}})

    def test_a_pandas_sample_keeps_big_ids_and_decimals_exact(self):
        from decimal import Decimal

        frame = pd.DataFrame({
            'id': pd.array([9007199254740993, 1], dtype='Int64'),
            'amount': [Decimal('12345678901234567890.123456789'), None],
            'small': [1, 2],
        })
        self.assertEqual(sample_rows(frame), [
            ['9007199254740993', '12345678901234567890.123456789', 1],
            [1, None, 2],
        ])

    def test_a_polars_sample_keeps_decimals_int128_and_nested_values_exact(self):
        from decimal import Decimal

        import polars as pl

        from mage_ai.data_preparation.models.block.outputs import _polars_preview_rows

        frame = pl.DataFrame({
            'amount': pl.Series([Decimal('12345678901234567890.123456789'), None],
                                dtype=pl.Decimal(38, 9)),
            'big': pl.Series([2**127 - 1, 3], dtype=pl.Int128),
            'nested': [{'id': 2**62}, {'id': 1}],
        })
        self.assertEqual(_polars_preview_rows(frame), [
            ['12345678901234567890.123456789', str(2**127 - 1), {'id': str(2**62)}],
            [None, 3, {'id': 1}],
        ])
