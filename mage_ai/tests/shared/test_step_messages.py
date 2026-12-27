"""The lines a database client prints about its steps (F-36)."""
import contextlib
import io
import re
import unittest

from mage_ai.shared.logger import VerboseFunctionExec, VerbosePrintHandler


class StepMessagesTest(unittest.TestCase):
    def printed(self, action):
        writes = []

        class Output(io.StringIO):
            def write(self, text):
                writes.append(text)
                return len(text)

        with contextlib.redirect_stdout(Output()):
            action()
        # What another block prints between two writes never lands inside a line.
        for text in writes:
            self.assertTrue(text.endswith('\n') or not text.strip(), repr(text))
        return re.sub(r'\d+\.\d s', 'N s', ''.join(writes))

    def test_a_step_is_a_line_when_it_starts_and_one_when_it_ends(self):
        def action():
            printer = VerbosePrintHandler('DuckDB initialized', verbose=True)
            with printer.print_msg('Loading data with query\n\nselect 1\n'):
                pass

        found = self.printed(action).split('\n', 1)[1]
        self.assertEqual(found, '└─ Loading data with query\n\nselect 1\n...\n'
                                '└─ Loading data with query: done in N s\n')

    def test_a_step_that_fails_says_so(self):
        def action():
            with self.assertRaises(ValueError):
                with VerboseFunctionExec('Cleaning'):
                    raise ValueError

        self.assertEqual(self.printed(action), 'Cleaning...\nCleaning: failed after N s\n')

    def test_a_quiet_client_prints_nothing(self):
        def action():
            with VerbosePrintHandler('x').print_msg('y'):
                pass

        self.assertEqual(self.printed(action), '')
