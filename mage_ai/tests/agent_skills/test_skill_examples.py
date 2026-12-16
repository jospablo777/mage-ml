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
