"""
The Rust kernels of the output analysis against the Python functions they replace: the
JSON MageML stores (simplejson, NaN as null) is the same text, on frames of every column
kind the kernels take, with nulls, ties, one row, empty buckets and large values.
"""
import os
from contextlib import contextmanager

import numpy as np
import pandas as pd
import simplejson

from mage_ai.data_cleaner.analysis import charts, native
from mage_ai.data_cleaner.column_types.constants import ColumnType
from mage_ai.shared.parsers import encode_complex
from mage_ai.tests.base_test import TestCase


@contextmanager
def python_only():
    previous = os.environ.get('MAGE_ANALYSIS_NATIVE')
    os.environ['MAGE_ANALYSIS_NATIVE'] = 'off'
    try:
        yield
    finally:
        if previous is None:
            del os.environ['MAGE_ANALYSIS_NATIVE']
        else:
            os.environ['MAGE_ANALYSIS_NATIVE'] = previous


def stored(value) -> str:
    return simplejson.dumps(value, default=encode_complex, ignore_nan=True)


def frame(rows: int, seed: int, unit: str = 'us', tz='UTC') -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp('2026-01-01 00:00:00.123456')
    at = pd.Series(start + pd.to_timedelta(rng.integers(0, 10**6, rows), unit='s'))
    if tz:
        at = at.dt.tz_localize(tz)
    at = at.astype(f'datetime64[{unit}, {tz}]' if tz else f'datetime64[{unit}]')
    at[rng.random(rows) < 0.1] = pd.NaT
    amount = rng.normal(100, 30, rows)
    amount[rng.random(rows) < 0.2] = np.nan
    text = pd.Series(rng.choice(['a', 'b', 'c', 'Zürich', ''], rows), dtype=object)
    text[rng.random(rows) < 0.15] = None
    flags = pd.Series(rng.integers(0, 2, rows).astype(bool), dtype=object)
    flags[rng.random(rows) < 0.1] = None
    return pd.DataFrame({
        'at': at,
        'amount': amount,
        'qty': rng.integers(-5, 5, rows).astype(np.int64),
        'big': rng.integers(2**61, 2**62, rows).astype(np.int64),
        # numpy's min and max between -0.0 and 0.0 differ by platform: no -0.0 here.
        'ratio': rng.choice([0.1, 0.2, 0.30000000000000004, 0.0, 1e-7, 1e300], rows),
        'category': pd.Series(rng.choice(['x', 'y', 'z'], rows), dtype='str'),
        'text': text,
        'active': rng.integers(0, 2, rows).astype(bool),
        'flags': flags,
        'binary': rng.integers(0, 2, rows).astype(np.int64),
        'ratio_category': rng.choice([0.1, 0.2, 0.30000000000000004, -0.0, 0.0, 1e-7], rows),
    })


FEATURES = [
    dict(uuid='amount', column_type=ColumnType.NUMBER_WITH_DECIMALS),
    dict(uuid='qty', column_type=ColumnType.NUMBER),
    dict(uuid='big', column_type=ColumnType.NUMBER),
    dict(uuid='ratio', column_type=ColumnType.NUMBER_WITH_DECIMALS),
    dict(uuid='category', column_type=ColumnType.CATEGORY),
    dict(uuid='text', column_type=ColumnType.CATEGORY_HIGH_CARDINALITY),
    dict(uuid='active', column_type=ColumnType.TRUE_OR_FALSE),
    dict(uuid='flags', column_type=ColumnType.TRUE_OR_FALSE),
    dict(uuid='binary', column_type=ColumnType.TRUE_OR_FALSE),
    dict(uuid='ratio_category', column_type=ColumnType.CATEGORY),
]


class TimeSeriesKernelTest(TestCase):
    def assert_same(self, df, features, column='at'):
        native_result = native.time_series(df, features, column)
        self.assertIsNot(native_result, native.UNAVAILABLE, 'the kernel did not run')
        with python_only():
            python_result = charts.build_time_series_data(df, features, column)
        self.assertEqual(stored(native_result), stored(python_result))

    def test_matches_python_on_every_column_kind(self):
        for rows, seed in [(2, 1), (3, 2), (17, 3), (500, 4), (20_000, 5)]:
            with self.subTest(rows=rows, seed=seed):
                self.assert_same(frame(rows, seed), FEATURES)

    def test_matches_python_on_each_datetime_resolution_and_zone(self):
        for unit in ('ns', 'us', 'ms', 's'):
            for tz in ('UTC', 'America/Costa_Rica', None):
                with self.subTest(unit=unit, tz=tz):
                    self.assert_same(frame(300, 7, unit, tz), FEATURES)

    def test_short_spans_and_one_value(self):
        df = frame(50, 8)
        df['at'] = pd.Timestamp('2026-01-01', tz='UTC')
        self.assert_same(df, FEATURES)
        df['at'] = pd.Series(
            pd.Timestamp('2026-01-01', tz='UTC') + pd.to_timedelta(np.arange(50), unit='ms')
        )
        self.assert_same(df, FEATURES)
        one = frame(50, 9)
        one.loc[1:, 'at'] = pd.NaT
        self.assertIsNone(native.time_series(one, FEATURES, 'at'))
        with python_only():
            self.assertIsNone(charts.build_time_series_data(one, FEATURES, 'at'))

    def test_empty_buckets_and_all_null_features(self):
        df = frame(200, 10)
        df['at'] = df['at'].where(df.index % 50 != 0, pd.Timestamp('2030-01-01', tz='UTC'))
        df['amount'] = np.nan
        df['text'] = None
        self.assert_same(df, FEATURES)

    def test_a_feature_named_twice_runs_python(self):
        features = [FEATURES[0], FEATURES[0]]
        self.assertIs(native.time_series(frame(30, 13), features, 'at'), native.UNAVAILABLE)

    def test_no_features(self):
        self.assert_same(frame(30, 11), [])

    def test_columns_the_kernel_does_not_take_run_python(self):
        df = frame(30, 12)
        df['mixed'] = pd.Series([1, 'a'] * 15, dtype=object)
        df['small'] = df['qty'].astype(np.int32)
        for uuid in ('mixed', 'small'):
            features = [dict(uuid=uuid, column_type=ColumnType.CATEGORY)]
            self.assertIs(native.time_series(df, features, 'at'), native.UNAVAILABLE)
            # The caller's result is still Python's.
            with python_only():
                expected = stored(charts.build_time_series_data(df, features, 'at'))
            self.assertEqual(stored(charts.build_time_series_data(df, features, 'at')), expected)


WORDS = [
    'Hello', 'world', 'ZÜRICH', 'straße', 'Ελλάδα', 'σοφία', 'Москва', '東京', '🚀', 'naïve',
    'it\'s', 'a.b', '(x)', '[y]', '{z}', 'c/d', 'e\\f', 'g&h', '`q`', '"r"', 'é', 'Ǆ',
    'ǅ', 'ﬃ', '',
]
SPACES = [' ', '  ', '\t', '\n', '\xa0', '　', '\x1c', '\x85', ' ', ' \r\n ']


def texts(rows: int, seed: int) -> list:
    rng = np.random.default_rng(seed)
    values = []
    for _ in range(rows):
        count = int(rng.integers(0, 7))
        parts = []
        for _ in range(count):
            parts.append(str(rng.choice(WORDS)))
            parts.append(str(rng.choice(SPACES)))
        values.append(str(rng.choice(['', ' ', '...', ','])) + ''.join(parts))
    return values


class TextStatisticsKernelTest(TestCase):
    def assert_same(self, series):
        from mage_ai.data_cleaner.statistics.calculator import StatisticsCalculator

        calculator = StatisticsCalculator({'t': ColumnType.TEXT})
        rust = calculator.statistics_overview(series, 't')
        with python_only():
            python = calculator.statistics_overview(series, 't')
        self.assertEqual(stored(rust), stored(python))
        return rust

    def test_matches_python_on_str_and_object_columns(self):
        for rows, seed in [(1, 1), (7, 2), (300, 3), (20_000, 4)]:
            values = texts(rows, seed)
            for dtype in ('str', object):
                with self.subTest(rows=rows, seed=seed, dtype=str(dtype)):
                    series = pd.Series(values, dtype=dtype)
                    self.assertIsNot(
                        native.text_statistics(series), native.UNAVAILABLE, 'the kernel did not run'
                    )
                    self.assert_same(series)

    def test_nulls_and_characters_python_lowercases_by_context(self):
        for dtype in ('str', object):
            series = pd.Series(['ΣΑΣ ok', None, 'İstanbul', 'plain words'], dtype=dtype)
            self.assertIs(native.text_statistics(series.dropna()), native.UNAVAILABLE)
            self.assert_same(series)

    def test_mixed_objects_run_python(self):
        series = pd.Series(['a b', 3, 'c'], dtype=object)
        self.assertIs(native.text_statistics(series), native.UNAVAILABLE)
        self.assert_same(series)
