"""What `mage run` prints about its blocks (run_progress.py)."""
from contextlib import redirect_stdout
from io import StringIO
from unittest import TestCase

from mage_ai.orchestration.run_progress import (
    Progress,
    print_run_summary,
    share_chain_retries,
)


def printed(function, *args, **kwargs):
    out = StringIO()
    with redirect_stdout(out):
        function(*args, **kwargs)
    return out.getvalue()


def counts(ran, passed=None):
    return dict(defined=ran, ran=ran, passed=ran if passed is None else passed)


class SummaryTest(TestCase):
    def test_a_failed_run_does_not_end_with_all_passed(self):
        # "6 tests in 10 blocks, all passed." under a failed export (F-14).
        text = printed(print_run_summary, [
            dict(block='load', seconds=1.0, tests=counts(6)),
            dict(block='export', seconds=2.0, tests=None, failed=True),
        ], True, blocks=10)
        self.assertIn('1 of 10 blocks failed; the 6 tests that ran passed.', text)
        self.assertNotIn('all passed', text)
        self.assertIn('2.00  failed', text)
        self.assertNotIn('-failed', text)

    def test_failed_tests_are_counted(self):
        text = printed(print_run_summary, [
            dict(block='load', seconds=1.0, tests=counts(6, 5), failed=True)], True)
        self.assertIn('1 of 1 blocks failed; of the 6 tests that ran, 1 failed.', text)
        self.assertIn('5/6 passed (failed)', text)

    def test_a_run_that_worked_says_so(self):
        text = printed(print_run_summary, [dict(block='load', seconds=1, tests=counts(2))], True)
        self.assertIn('2 tests in 1 blocks, all passed.', text)

    def test_a_block_that_needed_more_attempts_has_a_line(self):
        # It showed 0.31 s after 3 s of waits, and nothing else (F-50).
        rows = [
            dict(block='api', seconds=0.31, tests=None,
                 retries=dict(attempts=3, failed_seconds=12.04, waited_seconds=90.0)),
            dict(block='shape', seconds=0.0, tests=None),
            dict(block='export', seconds=1.0, tests=None, chain_retries=dict(
                shape=dict(attempts=2, failed_seconds=1.0, waited_seconds=5.0))),
        ]
        share_chain_retries(rows)
        text = printed(print_run_summary, rows, True)
        self.assertIn('api needed 3 attempts: 12.0 s in failed ones and 90.0 s waiting between '
                      'them.\n', text)
        self.assertIn('shape needed 2 attempts: 1.0 s in', text)
        self.assertNotIn('export needed', text)

    def test_a_compiled_chain_is_one_group_with_the_time_of_each_function(self):
        # The whole chain was charged to its last block (F-22).
        chain = [
            dict(block_uuid='pull', seconds=17.1, planned=False),
            dict(block_uuid='shape', seconds=0.0, planned=True),
            dict(block_uuid='export', seconds=11.2, planned=False),
        ]
        text = printed(print_run_summary, [
            dict(block='check', seconds=0.5, tests=None),
            dict(block='pull', seconds=0.0, tests=None),
            dict(block='shape', seconds=0.0, tests=None),
            dict(block='export', seconds=28.33, tests=counts(1), chain=chain,
                 chain_tests=[dict(name='shape: test_year', passed=True),
                              dict(name='export: test_rows', passed=True)]),
        ], True)
        lines = [line.split() for line in text.splitlines()]
        self.assertIn(['chain', 'of', '3', 'blocks', '28.33'], lines)
        self.assertIn(['pull', '17.10', '-'], lines)
        self.assertIn(['shape', '0.00', '1/1', 'passed,', 'query', 'only'], lines)
        self.assertIn(['export', '11.20', '1/1', 'passed'], lines)
        self.assertIn('2 tests in 4 blocks, all passed.', text)


class ProgressTest(TestCase):
    def test_each_block_says_its_position_time_and_tests(self):
        # The terminal showed "2/2 tests passed." without the block's name (F-18).
        progress = Progress(10)
        text = printed(progress.start, 'load')
        text += printed(progress.start, 'clean')
        text += printed(progress.done, 'load', dict(seconds=8.81, tests=counts(3)))
        text += printed(progress.done, 'clean', dict(planned=True))
        text += printed(progress.failed, 'export', 0.5)
        self.assertEqual(text.splitlines(), [
            '[ 1/10] load',
            '[ 2/10] clean',
            '[ 1/10] load done in 8.8 s, 3/3 tests passed',
            '[ 2/10] clean joins the compiled chain, which a later block runs',
            '[ 3/10] export failed after 0.50 s',
        ])
