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

    def test_a_number_column_holding_minus_zero_runs_python(self):
        # numpy's min and max between -0.0 and 0.0 differ by platform.
        df = frame(30, 14)
        df['ratio'] = -0.0
        features = [dict(uuid='ratio', column_type=ColumnType.NUMBER_WITH_DECIMALS)]
        self.assertIs(native.time_series(df, features, 'at'), native.UNAVAILABLE)
        self.assertIsNot(native.time_series(df, [FEATURES[0]], 'at'), native.UNAVAILABLE)
        self.assertIs(
            native.column_statistics(df['ratio'], ColumnType.NUMBER_WITH_DECIMALS),
            native.UNAVAILABLE,
        )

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


def typed_columns(rows: int, seed: int) -> dict:
    rng = np.random.default_rng(seed)

    def pick(values):
        return [str(rng.choice(values)) for _ in range(rows)]

    sentence = ' '.join(['word'] * 45)
    return {
        'category': pick(['red', 'green', 'blue', "'red'", ' blue ']),
        'high_cardinality': [f'c{i % 400}' for i in range(rows)],
        'text': [f'note {i} {rng.integers(10**9)}' for i in range(rows)],
        'long_text': [sentence if i % 3 else f'w{i % 5}' for i in range(rows)],
        'email': [f'user{i % 30}@example.com' if i % 2 else f'x{i % 7}' for i in range(rows)],
        'home_phone': pick(['555-123-4567', '(555) 123-4567', 'call me', '+1 555 123 4567']),
        'zip': pick(['12345', '12345-6789', 'none', '00501']),
        'zip_digits': pick(['12345', '90210', '00501', '10001']),
        'tags': pick(['[1, 2]', '(a, b)', 'plain', '[x]']),
        'when': pick(['2026-01-02', 'Jan 5, 2020', '1/2/2026', 'soon']),
        'decimals': pick(['1.5', '$2,000.25', '3', '-4.75', '50%']),
        'two': pick(['yes', 'no']),
        'two_with_null': pick(['yes', 'no', 'maybe']),
        'quoted_empty': pick(['""', "''", ' ', 'a', 'b', 'c', 'd']),
        'unicode': pick(['١٢٣', 'Zürich', '東京', '🚀', 'naïve']),
        'newlines': pick(['12\n', '1.5\n', 'a\nb', 'x']),
        'digits': pick(['1', '22', '333', '4,444', '5.0']),
    }


class InferTextTypeKernelTest(TestCase):
    def test_matches_python_on_every_branch(self):
        from mage_ai.data_cleaner.column_types import column_type_detector as detector

        for rows, seed in [(5, 1), (60, 2), (2_000, 3)]:
            columns = typed_columns(rows, seed)
            for dtype in ('str', object):
                df = pd.DataFrame({
                    name: pd.Series(values, dtype=dtype) for name, values in columns.items()
                })
                df.loc[df.index % 11 == 0, 'two_with_null'] = None
                df.loc[df.index % 13 == 0, 'text'] = None
                with self.subTest(rows=rows, dtype=str(dtype)):
                    for name in df.columns:
                        rust = native.infer_text_type(
                            df[name], name, 255, detector.TYPE_PATTERNS
                        )
                        with python_only():
                            python = detector.infer_column_type(
                                df[name], name, df[name].dtype, {}
                            )
                        if name == 'digits':
                            # Integers in text: Python decides by an int64 cast.
                            self.assertIs(rust, native.UNAVAILABLE)
                        else:
                            self.assertIsNot(rust, native.UNAVAILABLE, name)
                            self.assertEqual(rust, python, name)
                        self.assertEqual(
                            detector.infer_column_type(df[name], name, df[name].dtype, {}),
                            python,
                            name,
                        )


class WholeAnalysisTest(TestCase):
    def test_the_stored_analysis_is_the_same(self):
        from mage_ai.data_cleaner.data_cleaner import clean

        rows = 3_000
        rng = np.random.default_rng(21)
        df = frame(rows, 21).drop(columns=['flags'])
        for name, values in typed_columns(rows, 22).items():
            df[name] = pd.Series(values, dtype='str' if len(name) % 2 else object)
        df['sentence'] = texts(rows, 23)
        df['amount'] = df['amount'].where(rng.random(rows) > 0.05)

        def analysis():
            # The scatter plot samples rows with numpy's global generator.
            np.random.seed(0)
            result = clean(df, df_original=df, transform=False, verbose=False)
            return stored(dict(
                column_types=result['column_types'],
                statistics=result['statistics'],
                insights=result['insights'],
                suggestions=result['suggestions'],
            ))

        rust = analysis()
        with python_only():
            python = analysis()
        self.assertEqual(rust, python)


class CapitalizationKernelTest(TestCase):
    def test_matches_python(self):
        from mage_ai.data_cleaner.cleaning_rules.reformat_values import (
            StandardizeCapitalizationSubRule,
        )

        pools = {
            'upper': ['ABC', 'DEF GH', 'X1'],
            'lower': ['abc', 'def gh', 'x1'],
            'mixed': ['Abc', 'dEf', 'Ghi Jkl'],
            'symbols': ['12-34', '!!', '(a)', '...b'],
            'unicode': ['ÉCOLE', 'école', 'Ünïcode', 'ΑΒΓ', 'αβγ', '東京'],
        }
        rng = np.random.default_rng(31)
        frames = []
        for _ in range(40):
            weights = rng.dirichlet(np.ones(len(pools)))
            rows = int(rng.integers(1, 300))
            kinds = rng.choice(list(pools), rows, p=weights)
            frames.append([str(rng.choice(pools[kind])) for kind in kinds])
        frames += [['ABC'] * 5, ['abc'] * 5, ['ABC', 'abc'], ['Abc', 'ABC', 'abc', 'abc']]
        for index, values in enumerate(frames):
            for dtype in ('str', object):
                series = pd.Series(values, dtype=dtype)
                df = pd.DataFrame({'c': series})
                arguments = (
                    lambda *a, **k: None,
                    {},
                    {'c': ColumnType.CATEGORY},
                    df,
                    {'c': str},
                    {'c/count': len(values)},
                )
                with self.subTest(index=index, dtype=str(dtype)):
                    self.assertIsNot(
                        native.capitalization(series, len(values)), native.UNAVAILABLE
                    )
                    rust = StandardizeCapitalizationSubRule(*arguments)
                    rust.evaluate('c')
                    with python_only():
                        python = StandardizeCapitalizationSubRule(*arguments)
                        python.evaluate('c')
                    self.assertEqual((rust.uppercase, rust.lowercase),
                                     (python.uppercase, python.lowercase))


def statistics_cases():
    rng = np.random.default_rng(41)
    n = 500
    normal = rng.normal(100, 30, n)
    normal[:5] = [1000, -900, 5000, 100, 100]
    with_nan = normal.copy()
    with_nan[rng.random(n) < 0.2] = np.nan
    stamps = pd.Series(pd.Timestamp('2026-01-01 00:00:00.123456') + pd.to_timedelta(
        rng.integers(0, 10**6, n), unit='s'))
    nanos = pd.Series(pd.Timestamp('2026-01-01') + pd.to_timedelta(
        rng.integers(0, 10**12, n), unit='ns'))
    T = ColumnType
    text = pd.Series(rng.choice(['red', 'green', 'blue', None], n), dtype=object)
    nan_text = pd.Series(rng.choice(['red', 'green', 'blue'], n), dtype=object)
    nan_text[rng.random(n) < 0.3] = np.nan
    cases = {
        'ints': (pd.Series(rng.integers(-1000, 1000, n)), T.NUMBER),
        'int_outliers': (pd.Series(normal.round().astype(np.int64)), T.NUMBER),
        'big_ints': (pd.Series(rng.integers(2**60, 2**62, n)), T.NUMBER),
        'floats': (pd.Series(normal), T.NUMBER_WITH_DECIMALS),
        'floats_nan': (pd.Series(with_nan), T.NUMBER_WITH_DECIMALS),
        'constant': (pd.Series([7] * 20), T.NUMBER),
        'one': (pd.Series([3.5]), T.NUMBER_WITH_DECIMALS),
        'two': (pd.Series([1, 2]), T.NUMBER),
        'all_outliers': (pd.Series([5, 5, 5, 5, 6]), T.NUMBER),
        'all_nan': (pd.Series([np.nan, np.nan]), T.NUMBER_WITH_DECIMALS),
        'float_keys': (pd.Series(rng.choice([0.1, 1e-7, 1e16, 100.0, np.nan], n)), T.CATEGORY),
        'nan_mode': (pd.Series([1.0, np.nan, np.nan, 2.0]), T.CATEGORY),
        'zero_mode': (pd.Series([0, 0, 1]), T.TRUE_OR_FALSE),
        'bools': (pd.Series(rng.integers(0, 2, n).astype(bool)), T.TRUE_OR_FALSE),
        'false_mode': (pd.Series([False, False, True]), T.TRUE_OR_FALSE),
        'str_category': (pd.Series(rng.choice(['x', 'y', 'z', None], n), dtype='str'),
                         T.CATEGORY),
        'object_none': (text, T.CATEGORY_HIGH_CARDINALITY),
        'object_nan': (nan_text, T.CATEGORY),
        'null_first_one_value': (pd.Series(['a', None, None], dtype='str'), T.CATEGORY),
        'sentences': (pd.Series(texts(300, 42), dtype='str'), T.TEXT),
        'utc': (stamps.dt.tz_localize('UTC'), T.DATETIME),
        'naive': (stamps, T.DATETIME),
        'zone': (stamps.dt.tz_localize('America/Costa_Rica'), T.DATETIME),
        'nanoseconds': (nanos.dt.tz_localize('UTC'), T.DATETIME),
        'with_nat': (stamps.where(rng.random(n) > 0.2).dt.tz_localize('UTC'), T.DATETIME),
        'all_nat': (pd.Series([pd.NaT, pd.NaT], dtype='datetime64[ns, UTC]'), T.DATETIME),
    }
    emails = [str(v) for v in rng.choice([
        'a@b.co', 'x.y+z@mail-1.example.org', 'a@b.co\n', 'bad', 'missing', 'invalid@',
        'no at sign', 'a@b c.d', 'me@x', 'two@at@x.io', '', 'MISSING'], 3000)]
    phones = [str(v) for v in rng.choice([
        '555-123-4567', '(555) 123-4567', '+1 555 123 4567', 'call me', 'missing', '12',
        '555\u00a0123\u00a04567'], 3000)]
    zips = [str(v) for v in rng.choice(['12345', '12345-6789', 'none', '1234', 'invalid'], 3000)]
    for dtype in ('str', object):
        tag = 'str' if dtype == 'str' else 'object'
        for name, values, column_type in [
            ('emails', emails, T.EMAIL),
            ('phones', phones, T.PHONE_NUMBER),
            ('zips', zips, T.ZIP_CODE),
        ]:
            series = pd.Series(values, dtype=dtype)
            series[rng.random(len(values)) < 0.1] = None
            cases[f'{name}_{tag}'] = (series, column_type)
    return cases


class ColumnStatisticsKernelTest(TestCase):
    def test_matches_python(self):
        from mage_ai.data_cleaner.statistics.calculator import StatisticsCalculator

        for name, (series, column_type) in statistics_cases().items():
            with self.subTest(name):
                calculator = StatisticsCalculator({name: column_type})
                self.assertIsNot(
                    native.column_statistics(series, column_type), native.UNAVAILABLE
                )
                rust = calculator.statistics_overview(series, name)
                with python_only():
                    python = calculator.statistics_overview(series, name)
                self.assertEqual(stored(rust), stored(python))


class StripTextTest(TestCase):
    def test_clean_series_is_the_same_for_every_type(self):
        from mage_ai.data_cleaner.shared.utils import clean_series

        rng = np.random.default_rng(51)
        pools = {
            ColumnType.CATEGORY: [' a ', '"b"', '', "'c'", 'd\xa0', ' ', '"', 'Zürich '],
            ColumnType.TEXT: [' some words ', '"quoted text"', "it's", ''],
            ColumnType.EMAIL: [' a@b.co ', '"x@y.z"', 'bad', ''],
            ColumnType.NUMBER: [' 12 ', '"3"', '1,000', "'7'", ''],
            ColumnType.NUMBER_WITH_DECIMALS: [' 1.5 ', '$2', '50%', '"3.25"'],
            ColumnType.ZIP_CODE: [' 12345 ', '"90210"', ''],
            ColumnType.PHONE_NUMBER: [' 555-123-4567 ', '"(555) 123-4567"'],
            ColumnType.DATETIME: [' 2026-01-02 ', '"Jan 5, 2020"', 'soon'],
            ColumnType.LIST: [' [1, 2] ', '"(a, b)"', '[]'],
        }
        for column_type, pool in pools.items():
            values = [str(rng.choice(pool)) for _ in range(200)]
            for dtype in ('str', object):
                series = pd.Series(values, dtype=dtype, name='c')
                series[::9] = None
                with self.subTest(column_type=column_type.value, dtype=str(dtype)):
                    self.assertIsNotNone(native.strip_text(series))
                    for dropna in (False, True):
                        rust = clean_series(series, column_type, dropna=dropna)
                        with python_only():
                            python = clean_series(series, column_type, dropna=dropna)
                        pd.testing.assert_series_equal(rust, python)
                        self.assertEqual(
                            [type(v) for v in rust], [type(v) for v in python]
                        )
