"""
rich in the editor's kernel (mage_ai/shared/rich_output.py, I-1008): not as Jupyter, colors
on, no live redraws, 100 columns; the user's own settings kept.
"""
import io
import os
import unittest
from unittest.mock import patch


class RichOutputTest(unittest.TestCase):
    def setUp(self):
        import rich
        import rich.console

        self.original = rich.console._is_jupyter
        self.addCleanup(setattr, rich.console, '_is_jupyter', self.original)
        # The console as it was: set to None, the CLI's console made with soft_wrap
        # (cli/app.py) was gone, and CLI tests after these in the same process had their
        # messages cut at 80 columns.
        self.addCleanup(setattr, rich, '_console', rich._console)

    def configured(self, **environ):
        from mage_ai.shared import rich_output

        clean = {k: v for k, v in os.environ.items() if k not in rich_output.SETTINGS}
        clean.update(environ)
        with patch.dict(os.environ, clean, clear=True):
            rich_output.configure()
            return {k: os.environ.get(k) for k in rich_output.SETTINGS}

    def test_a_console_made_in_the_kernel_is_a_color_terminal_of_100_columns(self):
        import rich
        import rich.console

        rich.console._is_jupyter = lambda: True
        rich._console = rich.console.Console()  # as made before, for Jupyter
        self.assertTrue(rich._console.is_jupyter)
        from mage_ai.shared import rich_output

        with patch.dict(os.environ, {}, clear=False):
            for name in rich_output.SETTINGS:
                os.environ.pop(name, None)
            rich_output.configure()
            console = rich.console.Console(file=io.StringIO())
            self.assertFalse(console.is_jupyter)
            self.assertTrue(console.is_terminal)
            self.assertFalse(console.is_interactive)
            self.assertEqual(console.width, 100)
            # The default console of rich.print is made again, not for Jupyter.
            self.assertIsNone(rich._console)
            self.assertFalse(rich.get_console().is_jupyter)
            console.print('[red]x[/red]')
            self.assertIn('\x1b[31m', console.file.getvalue())

    def test_the_users_settings_win(self):
        found = self.configured(COLUMNS='160', TTY_INTERACTIVE='1')
        self.assertEqual(found, dict(TTY_COMPATIBLE='1', TTY_INTERACTIVE='1', COLUMNS='160'))


class RichLoggerTest(unittest.TestCase):
    def test_messages_are_written_once_by_rich(self):
        import logging

        import rich
        import rich.console
        from rich.logging import RichHandler

        # RichHandler writes with rich's global console; its file is set below.
        self.addCleanup(setattr, rich, '_console', rich._console)

        from mage_ai.shared.rich_output import rich_logger

        root = logging.getLogger()
        stream = io.StringIO()
        plain = logging.StreamHandler(stream)
        root.addHandler(plain)
        self.addCleanup(root.removeHandler, plain)
        logger = rich_logger('mage_test_rich_logger')
        again = rich_logger('mage_test_rich_logger')
        self.assertIs(logger, again)
        handlers = [h for h in logger.handlers if isinstance(h, RichHandler)]
        self.assertEqual(len(handlers), 1)
        # A console of its own: the handler's is rich's global one, and setting its file
        # sent the rest of the process's rich output to this test's buffer.
        handlers[0].console = rich.console.Console(file=io.StringIO())
        logger.info('loaded 3 rows')
        self.assertIn('loaded 3 rows', handlers[0].console.file.getvalue())
        # Not a second time through the root logger.
        self.assertEqual(stream.getvalue(), '')
