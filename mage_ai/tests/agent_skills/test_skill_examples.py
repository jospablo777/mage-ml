"""
Skill examples that need no service, run as written: what they claim to do, they do.
Examples that need a database, a server or object storage run in integration_tests.
"""
import re
import textwrap
import unittest
from pathlib import Path

import pandas as pd

SKILLS = Path(__file__).resolve().parents[3] / '.agents' / 'skills'


def python_blocks(skill: str):
    text = (SKILLS / skill / 'SKILL.md').read_text(encoding='utf-8')
    return [textwrap.dedent(body) for _, body in
            re.findall(r'^( *)```python\n(.*?)^\1```', text, re.S | re.M)]


class RobustnessGuardTest(unittest.TestCase):
    def guard(self):
        namespace = {'transformer': lambda function: function}
        exec(python_blocks('mageml-robustness')[0], namespace)
        return namespace['check_orders_volume']

    def test_a_usual_day_passes_through(self):
        orders = pd.DataFrame({'id': range(900)})

        result = self.guard()(orders, day='2026-01-31', expected_orders=1000)

        self.assertIs(result, orders, 'the guard returns the frame unchanged')

    def test_a_thin_day_stops_the_run_with_what_to_do(self):
        with self.assertRaisesRegex(ValueError, 'under half of the usual 1000') as caught:
            self.guard()(pd.DataFrame({'id': range(10)}), day='2026-01-31',
                         expected_orders=1000)

        self.assertIn('nothing was written', str(caught.exception))


class ConvertCodeReferenceTest(unittest.TestCase):
    def setUp(self):
        import os
        import tempfile

        self.folder = tempfile.mkdtemp()
        self.cwd = os.getcwd()
        os.chdir(self.folder)
        self.addCleanup(os.chdir, self.cwd)
        os.makedirs('reference')
        self.reference = pd.DataFrame({'day': ['2026-01-31', '2026-01-30'], 'orders': [5, 3]})
        self.reference.to_parquet('reference/orders_daily.parquet')
        namespace = {'test': lambda function: function}
        exec(python_blocks('mageml-convert-code')[1], namespace)
        self.check = namespace['test_matches_the_original']

    def test_the_same_rows_in_another_order_pass(self):
        self.check(self.reference.iloc[::-1])

    def test_a_changed_value_fails(self):
        changed = self.reference.assign(orders=[5, 4])

        with self.assertRaises(AssertionError):
            self.check(changed)


class PandasAndPolarsExamplesTest(unittest.TestCase):
    def setUp(self):
        import os
        import tempfile
        import warnings

        folder = tempfile.mkdtemp()
        cwd = os.getcwd()
        os.chdir(folder)
        self.addCleanup(os.chdir, cwd)
        catcher = warnings.catch_warnings()
        catcher.__enter__()
        self.addCleanup(catcher.__exit__, None, None, None)
        warnings.simplefilter('error', DeprecationWarning)
        self.customers = pd.DataFrame({'customer_id': [1, 2], 'segment': ['a', 'b']})

    def test_the_pandas_block_labels_shares_and_refuses_duplicate_keys(self):
        namespace = {'transformer': lambda function: function, 'test': lambda function: function}
        exec(python_blocks('mageml-pandas')[0], namespace)
        orders = pd.DataFrame({'customer_id': [1, 1, 2], 'amount': [150.0, 50.0, 5.0]})

        scored = namespace['score_orders'](orders, self.customers)

        self.assertEqual(scored['size'].tolist(), ['large', 'medium', 'small'])
        self.assertEqual(scored['customer_share'].tolist(), [0.75, 0.25, 1.0])
        with self.assertRaises(pd.errors.MergeError):
            namespace['score_orders'](orders, pd.concat([self.customers, self.customers]))
        # The block's own tests pass on its output and fail on what they guard against.
        namespace['test_shares_of_a_customer_add_up_to_one'](scored)
        namespace['test_every_order_has_a_segment'](scored)
        with self.assertRaisesRegex(AssertionError, 'Shares do not add up to 1'):
            namespace['test_shares_of_a_customer_add_up_to_one'](
                scored.assign(customer_share=0.5))
        unknown = namespace['score_orders'](
            pd.DataFrame({'customer_id': [9], 'amount': [1.0]}), self.customers)
        with self.assertRaisesRegex(AssertionError, '1 orders have a customer'):
            namespace['test_every_order_has_a_segment'](unknown)

    def test_the_polars_block_reads_only_the_runs_day(self):
        import datetime as dt
        import os

        import polars as pl

        os.makedirs('data/orders')
        pl.DataFrame({
            'customer_id': [1, 1, 2, 2],
            'amount': [5.0, 15.0, 10.0, 99.0],
            'ordered_at': [dt.datetime(2026, 1, 31, 9), dt.datetime(2026, 1, 31, 10),
                           dt.datetime(2026, 1, 31, 11), dt.datetime(2026, 1, 30, 12)],
        }).write_parquet('data/orders/part-0.parquet')
        namespace = {'transformer': lambda function: function}
        exec(python_blocks('mageml-polars')[0], namespace)

        result = namespace['revenue_by_segment'](self.customers, day='2026-01-31')

        self.assertEqual(result.to_dicts(), [
            {'segment': 'a', 'orders': 2, 'revenue': 20.0, 'top_share': 0.75},
            {'segment': 'b', 'orders': 1, 'revenue': 10.0, 'top_share': 1.0},
        ], 'the 30th is left out; shares are within each segment')


class PandasThreeFactsTest(unittest.TestCase):
    """Each row of the pandas skill's 'pandas 3 in one table', on the installed pandas."""

    def test_text_is_str_and_takes_only_text(self):
        text = pd.Series(['a', None])

        self.assertEqual(str(text.dtype), 'str')
        self.assertFalse(text.dtype == object)
        self.assertTrue(pd.api.types.is_string_dtype(text))
        self.assertTrue(pd.isna(text.iloc[1]))
        frame = pd.DataFrame({'t': ['a'], 'n': [1]})
        self.assertEqual(frame.select_dtypes(include='str').columns.tolist(), ['t'])
        with self.assertRaisesRegex(TypeError, "for dtype 'str'"):
            text[0] = 1

    def test_chained_and_column_inplace_assignments_change_nothing(self):
        import warnings

        frame = pd.DataFrame({'a': [1.0, None, 3.0], 'b': [0, 0, 0]})
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            frame[frame['a'] > 1]['b'] = 9
            frame['b'][frame['a'] > 1] = 9
            frame['a'].fillna(0, inplace=True)

        self.assertEqual(frame['b'].tolist(), [0, 0, 0])
        self.assertTrue(pd.isna(frame['a'].iloc[1]))
        self.assertEqual([type(w.message).__name__ for w in caught],
                         ['ChainedAssignmentError'] * 3)
        frame.loc[frame['a'] > 1, 'b'] = 9
        self.assertEqual(frame['b'].tolist(), [0, 0, 9])
        self.assertEqual(frame.fillna({'a': 0})['a'].tolist(), [1.0, 0.0, 3.0])

    def test_parsed_times_are_microseconds(self):
        import io

        times = pd.to_datetime(pd.Series(['2024-03-22 11:36']), utc=True)

        self.assertEqual(str(times.dtype), 'datetime64[us, UTC]')
        read = pd.read_csv(io.StringIO('t\n2024-03-22 11:36:00\n'), parse_dates=['t'])
        self.assertEqual(str(read['t'].dtype), 'datetime64[us]')
        seconds = (times - pd.Timestamp('1970-01-01', tz='UTC')) // pd.Timedelta('1s')
        self.assertEqual(seconds.tolist(), [1711107360])
        self.assertEqual(times.astype('int64').tolist(), [1711107360 * 10**6])
        self.assertEqual(times.dt.as_unit('ns').astype('int64').tolist(), [1711107360 * 10**9])

    def test_old_frequency_names_raise_and_the_new_ones_work(self):
        for name in ('M', 'Q', 'Y', 'H'):
            with self.subTest(name=name), self.assertRaises(ValueError):
                pd.date_range('2024-01-01', periods=2, freq=name)
        for name in ('ME', 'QE', 'YE', 'MS', 'h', 'min', 's'):
            with self.subTest(name=name):
                self.assertEqual(len(pd.date_range('2024-01-01', periods=2, freq=name)), 2)

    def test_time_zones_are_zoneinfo(self):
        zone = pd.Timestamp('2024-01-01', tz='Europe/Madrid').tz

        self.assertEqual(type(zone).__module__, 'zoneinfo')
        self.assertFalse(hasattr(zone, 'localize'))

    def test_group_by_shows_present_categories_and_apply_gets_no_keys(self):
        frame = pd.DataFrame({
            'k': pd.Categorical(['a', 'a'], categories=['a', 'b']), 'v': [1, 2]})

        self.assertEqual(frame.groupby('k')['v'].sum().to_dict(), {'a': 3})
        self.assertEqual(frame.groupby('k', observed=False)['v'].sum().to_dict(),
                         {'a': 3, 'b': 0})
        plain = pd.DataFrame({'k': ['a', 'a', 'b'], 'v': [1, 2, 3]})
        seen = plain.groupby('k').apply(lambda group: (group.name, list(group.columns)))
        self.assertEqual(seen.to_dict(), {'a': ('a', ['v']), 'b': ('b', ['v'])})

    def test_integers_with_a_missing_value_and_col_expressions(self):
        self.assertEqual(str(pd.Series([1, None]).dtype), 'float64')
        self.assertEqual(str(pd.Series([1, None], dtype='Int64').dtype), 'Int64')
        frame = pd.DataFrame({'price': [2.0, 3.0], 'units': [3, 4]})
        self.assertEqual(
            frame.assign(total=pd.col('price') * pd.col('units'))['total'].tolist(),
            [6.0, 12.0])


class ControlFlowExampleTest(unittest.TestCase):
    def test_the_condition_follows_the_runs_day_and_the_join_takes_the_branch_that_ran(self):
        import contextlib
        import io

        namespace = {'condition': lambda f: f, 'data_exporter': lambda f: f}
        condition, publish = python_blocks('mageml-control-flow')
        exec(condition, namespace)
        exec(publish, namespace)

        self.assertTrue(namespace['is_first_of_month'](day='2026-02-01'))
        self.assertFalse(namespace['is_first_of_month'](day='2026-02-02'))
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            namespace['publish'](None, {'mode': 'refresh_incremental'})
        self.assertEqual(printed.getvalue().strip(), 'published refresh_incremental')
