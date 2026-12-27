"""The progress lines of a block's program (F-23)."""
import unittest
from unittest.mock import patch

from mage_ai.data_preparation.models.block.progress import (
    PROGRESS_MARKER,
    ProgressLines,
)


def marked(label, done, total):
    return f'{PROGRESS_MARKER}{label}\t{done}\t{total}\n'


class ProgressLinesTest(unittest.TestCase):
    def printed(self, lines, terminal, running=1):
        progress = ProgressLines()
        with patch('sys.stdout') as stdout, \
                patch('mage_ai.shared.stopping.running_count', return_value=running):
            stdout.isatty.return_value = terminal
            return [progress.text(line, str.upper) for line in lines] + [progress.end()]

    def test_a_log_gets_a_line_for_every_tenth(self):
        lines = self.printed([marked('Load', n, 200) for n in range(1, 201)], terminal=False)
        shown = [line for line in lines if line]
        self.assertEqual(len(shown), 11)
        self.assertEqual(shown[1], 'Load: 10 % (20 of 200)\n')
        self.assertEqual(shown[-1], 'Load: 100 % (200 of 200)\n')
        self.assertNotIn('\r', ''.join(shown))

    def test_a_terminal_gets_one_bar_that_other_lines_replace(self):
        half, text, whole, end = self.printed(
            [marked('Load', 1, 2), 'hello\n', marked('Load', 2, 2)], terminal=True)
        self.assertEqual(half, '\r\033[KLoad ' + '█' * 15 + '░' * 15 + ' 50 % (1 of 2)')
        self.assertEqual(text, '\r\033[KHELLO\n')
        self.assertTrue(whole.endswith('100 % (2 of 2)\n'))
        self.assertEqual(end, '')

    def test_an_unfinished_bar_ends_its_line(self):
        self.assertEqual(self.printed([marked('Load', 1, 2)], terminal=True)[-1], '\n')

    def test_blocks_that_run_at_once_do_not_draw_over_each_other(self):
        line = self.printed([marked('Load', 1, 2)], terminal=True, running=2)[0]
        self.assertEqual(line, 'Load: 50 % (1 of 2)\n')

    def test_an_unknown_total_and_a_damaged_line(self):
        lines = self.printed(
            [marked('Rows', 5, 0), marked('Rows', 6, 0), marked('Rows', 9, 0),
             f'{PROGRESS_MARKER}broken\n'], terminal=False)
        self.assertEqual(lines, ['Rows: 5\n', '', 'Rows: 9\n', '', ''])
