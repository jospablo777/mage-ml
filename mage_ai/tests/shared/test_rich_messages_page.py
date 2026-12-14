"""
docs/guides/blocks/rich-messages.mdx as written: its block runs, returns its DataFrame, and
writes its rich table, panel, progress bar and log line, each once.
"""
import contextlib
import io
import re
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'blocks' / 'rich-messages.mdx'


class RichMessagesPageTest(unittest.TestCase):
    def test_the_example_block_runs(self):
        import logging

        import rich
        from rich.logging import RichHandler

        # RichHandler writes with rich's global console; its file is set below. The test
        # makes its own: setting the file of one another test made sent the CLI's rich
        # prints of every later test to this test's buffer.
        self.addCleanup(setattr, rich, '_console', rich._console)
        rich._console = None

        code = re.search(r'```python rich_report.py\n(.*?)\n```', PAGE.read_text(),
                         re.DOTALL).group(1)
        namespace = {'data_loader': lambda f: f, '__name__': 'rich_report_page'}
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exec(compile(code, 'rich_report.py', 'exec'), namespace)
            logger = logging.getLogger('rich_report_page')
            handler = next(h for h in logger.handlers if isinstance(h, RichHandler))
            handler.console.file = stdout
            sales = namespace['load_sales']()
        text = stdout.getvalue()
        self.assertEqual(list(sales['sales']), [200, 200, 160])
        for expected in ('Sales by store', 'north', '560 in total', 'Loading stores',
                         'loaded 3 stores'):
            self.assertIn(expected, text)
        self.assertEqual(text.count('loaded 3 stores'), 1)
