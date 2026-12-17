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
        namespace = {'transformer': lambda function: function}
        exec(python_blocks('mageml-pandas')[0], namespace)
        orders = pd.DataFrame({'customer_id': [1, 1, 2], 'amount': [150.0, 50.0, 5.0]})

        scored = namespace['score_orders'](orders, self.customers)

        self.assertEqual(scored['size'].tolist(), ['large', 'medium', 'small'])
        self.assertEqual(scored['customer_share'].tolist(), [0.75, 0.25, 1.0])
        with self.assertRaises(pd.errors.MergeError):
            namespace['score_orders'](orders, pd.concat([self.customers, self.customers]))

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
