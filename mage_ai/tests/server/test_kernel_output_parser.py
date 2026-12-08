"""Printed output reaches the notebook whole unless MAX_PRINT_OUTPUT_LINES caps it."""
import unittest
from unittest.mock import patch

from mage_ai.server import kernel_output_parser


def stdout_message(lines):
    return dict(
        content=dict(name='stdout', text='\n'.join(f'line {i}' for i in range(lines))),
        header=dict(msg_type='stream'),
        parent_header=dict(msg_id='1'),
        metadata={},
    )


class PrintedOutputTest(unittest.TestCase):
    def test_long_output_is_not_cut_by_default(self):
        with patch.object(kernel_output_parser, 'MAX_PRINT_OUTPUT_LINES', None):
            parsed = kernel_output_parser.parse_output_message(stdout_message(5000))
        self.assertEqual(len(parsed['data']), 5000)
        self.assertEqual(parsed['data'][-1], 'line 4999')

    def test_a_set_cap_still_cuts(self):
        with patch.object(kernel_output_parser, 'MAX_PRINT_OUTPUT_LINES', 10):
            parsed = kernel_output_parser.parse_output_message(stdout_message(50))
        self.assertEqual(parsed['data'][-1], '... (output truncated)')
        self.assertEqual(len(parsed['data']), 11)


class RunMessagesTest(unittest.TestCase):
    def status(self, parent_type):
        return dict(
            content=dict(execution_state='idle'),
            header=dict(msg_type='status'),
            parent_header=dict(msg_id='session_1_0', msg_type=parent_type) if parent_type else {},
        )

    def test_only_messages_of_runs_or_of_no_request_reach_the_editor(self):
        """
        The kernel answers the editor's usage requests with busy and idle under their ids,
        which repeated runs' ids: their idle ended a run in the editor (I-1030).
        """
        self.assertTrue(kernel_output_parser.for_runs(self.status('execute_request')))
        self.assertTrue(kernel_output_parser.for_runs(self.status(None)))
        for other in ('usage_request', 'kernel_info_request', 'interrupt_request'):
            self.assertFalse(kernel_output_parser.for_runs(self.status(other)), other)
