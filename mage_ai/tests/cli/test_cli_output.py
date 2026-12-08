"""
What the CLI prints with rich reaches a pipe whole: long lines are not cut at 80 columns
(I-1033).
"""
import io
import subprocess
import sys
import unittest
from contextlib import redirect_stdout


class LongLinesTest(unittest.TestCase):
    def test_a_long_line_stays_one_line(self):
        import rich

        from mage_ai.cli.app import configure_output

        # As the CLI does when it starts; other tests reconfigure rich in this process.
        configure_output()
        line = 'see /a/very/long/path/' + 'segment/' * 20 + 'end'
        out = io.StringIO()
        with redirect_stdout(out):
            rich.print(line)
        self.assertEqual(out.getvalue(), line + '\n')

    def test_a_command_s_long_line_reaches_a_pipe_whole(self):
        code = (
            'import rich, mage_ai.cli.app; '
            "rich.print('R blocks can be set up. Create the R environment with `mage r init "
            "/some/project/path/that/is/long`; edit its rproject.toml to change packages.')"
        )
        done = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                              timeout=120)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(len(done.stdout.splitlines()), 1, done.stdout)
