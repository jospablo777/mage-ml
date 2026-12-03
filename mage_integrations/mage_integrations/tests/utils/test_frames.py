import unittest

import pandas as pd
import polars as pl

from mage_integrations.utils.frames import frame_from_records, records_from_frame


class FrameFromRecordsTest(unittest.TestCase):
    def test_integer_columns_with_nulls_stay_integers(self):
        records = [{'n': 2**53 + 1, 'm': 1}, {'n': None, 'm': None}]

        typed = frame_from_records(records, {'n': {'type': ['null', 'integer']}})
        inferred = frame_from_records(records)

        for frame in (typed, inferred):
            self.assertEqual(str(frame['n'].dtype), 'Int64')
            self.assertEqual(frame['n'][0], 2**53 + 1)
            self.assertTrue(pd.isna(frame['n'][1]))
        self.assertEqual(str(inferred['m'].dtype), 'Int64')

    def test_other_columns_keep_pandas_types(self):
        frame = frame_from_records([
            {'f': 1.5, 'b': True, 's': 'a', 'mixed': 1},
            {'f': None, 'b': None, 's': None, 'mixed': 'x'},
        ])

        self.assertEqual(frame['f'].dtype, 'float64')
        self.assertEqual(frame['b'].tolist(), [True, None])
        self.assertEqual(frame['mixed'].tolist(), [1, 'x'])

    def test_integers_out_of_int64_range_keep_their_values(self):
        frame = frame_from_records([{'n': 2**64 - 1}, {'n': None}, {'n': 2**63}])

        # Python integers: the comparison was numpy's, of floats (I-690).
        self.assertEqual(frame['n'].tolist(), [2**64 - 1, None, 2**63])
        self.assertIs(type(frame['n'][0]), int)

    def test_integers_past_int64_are_not_saturated(self):
        """I-690: 2**63 was written as 2**63 - 1."""
        frame = frame_from_records([{'n': 2**63}, {'n': 1}], {'n': {'type': ['integer']}})

        self.assertEqual(frame['n'].tolist(), [2**63, 1])

    def test_missing_keys_are_nulls(self):
        frame = frame_from_records([{'a': 1}, {'b': 'x'}])

        self.assertEqual(list(frame.columns), ['a', 'b'])
        self.assertEqual(len(frame), 2)


class RecordsFromFrameTest(unittest.TestCase):
    def test_arrow_lists_keep_integers_and_nulls(self):
        frame = pl.DataFrame({
            'ints': [[1, None], None],
            'f': [float('nan'), 1.5],
            'record': [{'a': 1}, None],
        }).to_pandas(use_pyarrow_extension_array=True)

        self.assertEqual(records_from_frame(frame), [
            {'ints': [1, None], 'f': None, 'record': {'a': 1}},
            {'ints': None, 'f': 1.5, 'record': None},
        ])

    def test_numpy_columns_use_none_for_missing_values(self):
        frame = pd.DataFrame({'s': pd.Series(['a', None], dtype='str'), 'f': [1.0, None]})

        self.assertEqual(records_from_frame(frame), [
            {'s': 'a', 'f': 1.0}, {'s': None, 'f': None},
        ])
