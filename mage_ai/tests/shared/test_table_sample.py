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
