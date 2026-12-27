"""
A command given a file, folder or pipeline that is not there says so in one line, not with a
traceback. The campaign ran every command with odd input: project-import of a missing zip,
project-export to a name too long for the file system, verify-fusion and preview of a missing
pipeline and feature-store compare of a folder printed Python tracebacks (Linux campaign,
L-054). DEBUG=1 still shows the traceback.
"""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

# The installed command, as people run it: the launcher, then the Rust front end or Python.
MAGE = os.path.join(os.path.dirname(sys.executable), 'mage')
TRACEBACK = ('Traceback (most recent call last)', '╭─')


class InputErrorsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        cls.env = {k: v for k, v in os.environ.items()
                   if k not in ('ENV', 'PYTEST_XDIST_WORKER', 'DEBUG')}
        cls.env.update(MAGE_DATA_DIR=str(Path(cls.folder.name, 'data')), COLUMNS='120',
                       NO_COLOR='1')
        cls.mage(['init', 'proj'])

    @classmethod
    def tearDownClass(cls):
        cls.folder.cleanup()

    @classmethod
    def mage(cls, args, **env):
        return subprocess.run(
            [sys.executable, '-m', 'mage_ai.cli.python_cli', *args], cwd=cls.folder.name,
            env=dict(cls.env, **env), capture_output=True, text=True, timeout=300,
        )

    def test_missing_files_folders_and_pipelines_get_one_line(self):
        for args, expected in (
            (['project-import', 'proj', 'missing.zip'], 'No such file or directory: missing.zip'),
            (['project-export', 'proj', 'x' * 300], 'File name too long: xxxx'),
            (['verify-fusion', 'proj', 'no_such_pipeline'], 'Pipeline no_such_pipeline'),
            (['preview', 'proj', ''], 'does not exist'),
            (['feature-store', 'compare', 'proj'], 'Is a directory: proj'),
        ):
            with self.subTest(args[0]):
                done = self.mage(args)
                output = done.stdout + done.stderr
                self.assertEqual(done.returncode, 1, output)
                self.assertFalse(any(marker in output for marker in TRACEBACK), output)
                self.assertIn(expected, output)
                self.assertIn('DEBUG=1', output)
                # It links the help of the command, which needs the command to be found.
                command = ' '.join(args[:2] if args[0] == 'feature-store' else args[:1])
                self.assertIn(f'mage help {command}', output)

    def test_debug_shows_the_traceback(self):
        done = self.mage(['project-import', 'proj', 'missing.zip'], DEBUG='1')
        self.assertNotEqual(done.returncode, 0)
        self.assertIn('FileNotFoundError', done.stdout + done.stderr)


@unittest.skipUnless(os.path.exists(MAGE), 'the mage command is not installed here')
class VersionTest(unittest.TestCase):
    def test_version_and_v_print_the_version(self):
        """`mage --version`, the first command many people type, was a usage error: "No
        such option: --version" (Linux campaign, L-057)."""
        from mage_ai.server.constants import VERSION

        env = {k: v for k, v in os.environ.items() if k not in ('ENV', 'PYTEST_XDIST_WORKER')}
        for flag in ('--version', '-V'):
            done = subprocess.run([MAGE, flag], env=env,
                                  capture_output=True, text=True, timeout=120)
            with self.subTest(flag):
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertEqual(done.stdout.strip(), f'mage-ml {VERSION}')
