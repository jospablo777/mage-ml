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
