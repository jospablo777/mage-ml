"""
docs/guides/pipelines/watch-from-the-terminal.mdx as written, through the mage command
users run: two runs, their list, health healthy then failing (exit 3) after the loader
breaks, the logs command, degraded after the fix, and the triggers.
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mage_ai.tests.cli.test_rust_cli import binary

PAGE = Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines' / \
    'watch-from-the-terminal.mdx'


class WatchTutorialTest(unittest.TestCase):
    def setUp(self):
        if binary() is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed')
            self.skipTest('mage-cli is not built')
        self.work = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.work, True)
        self.env = dict(os.environ, MAGE_DATA_DIR=os.path.join(self.work, 'data'),
                        MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/mage.db',
                        DISABLE_AUTO_BROWSER_OPEN='1')
        self.env.pop('ENV', None)
        self.mage = os.path.join(os.path.dirname(sys.executable), 'mage')

    def run_mage(self, line):
        return subprocess.run([self.mage, *line.split()[1:]], cwd=self.work, env=self.env,
                              capture_output=True, text=True, timeout=600)

    def test_the_tutorial_runs_as_written(self):
        text = PAGE.read_text()
        commands = [line for block in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
                    for line in block.splitlines() if line.startswith('mage ')]
        self.assertEqual(commands[:3], ['mage init demo', 'mage run demo example_pipeline',
                                        'mage run demo example_pipeline'])
        for line in commands[:3]:
            self.assertEqual(self.run_mage(line).returncode, 0, line)

        runs = self.run_mage('mage runs list demo')
        self.assertEqual(runs.stdout.count('3/3 done'), 2, runs.stdout)
        self.assertIn('load_titanic', self.run_mage('mage runs show demo 2').stdout)
        healthy = self.run_mage('mage health demo example_pipeline --once')
        self.assertEqual(healthy.returncode, 0, healthy.stderr)
        self.assertTrue(healthy.stdout.startswith('example_pipeline: HEALTHY'))

        # 4. Break it: the page's line at the top of the loader's function.
        raise_line = re.search(r'```python\n(.*?)\n```', text, re.DOTALL).group(1)
        loader = Path(self.work, 'demo', 'data_loaders', 'load_titanic.py')
        original = loader.read_text()
        loader.write_text(re.sub(r'(def \w+\(.*?\).*?:\n)', lambda m: m.group(1) + raise_line
                                 + '\n', original, count=1))
        self.assertNotEqual(self.run_mage('mage run demo example_pipeline').returncode, 0)
        failing = self.run_mage('mage health demo example_pipeline --once')
        self.assertEqual(failing.returncode, 3)
        self.assertIn('example_pipeline: FAILING', failing.stdout)
        self.assertIn('The newest finished run (3) failed.', failing.stdout)
        self.assertIn('Next:', failing.stdout)
        logs = self.run_mage('mage logs demo 3 --level error')
        self.assertEqual(logs.returncode, 0)
        self.assertIn('ran with mage run', logs.stderr)

        loader.write_text(original)
        self.assertEqual(self.run_mage('mage run demo example_pipeline').returncode, 0)
        degraded = self.run_mage('mage health demo example_pipeline --once')
        self.assertEqual(degraded.returncode, 3)
        self.assertIn('DEGRADED', degraded.stdout)

        for line in ('mage triggers list demo', 'mage triggers show demo 1'):
            answer = self.run_mage(line)
            self.assertEqual(answer.returncode, 0, answer.stderr)
            self.assertIn('Command line', answer.stdout)
