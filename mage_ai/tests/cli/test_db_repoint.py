"""
`mage db repoint`: a project moved to another path gets back its triggers, secrets and jobs,
which the metadata database keeps under the path it had (L-285).
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


class DbRepointCliTest(unittest.TestCase):
    def test_a_moved_project_gets_its_trigger_back(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        env = dict(os.environ, MAGE_DATA_DIR=os.path.join(directory, 'data'),
                   DISABLE_USAGE_STATISTICS='1', MAGE_SCHEDULER_LEASE='off')
        cli = [sys.executable, '-m', 'mage_ai.cli.main']

        def mage(*args, code=0):
            # In the test's folder: with ENV=test_mage the CLI keeps its database in test.db
            # of its working directory, which both paths of the project share here.
            result = subprocess.run(cli + list(args), cwd=directory, env=env,
                                    capture_output=True, text=True, timeout=300)
            self.assertEqual(result.returncode, code, result.stdout + result.stderr)
            return result.stdout

        mage('init', 'old')
        old = Path(directory) / 'old'
        pipeline = old / 'pipelines' / 'load'
        pipeline.mkdir(parents=True)
        (pipeline / '__init__.py').write_text('')
        (pipeline / 'metadata.yaml').write_text(textwrap.dedent('''
            blocks: []
            name: load
            type: python
            uuid: load
        '''))
        mage('triggers', 'create', str(old), 'load', '--name', 'made_in_app',
             '--schedule', '@daily')
        new = Path(directory) / 'new'
        shutil.copytree(old, new)
        shutil.rmtree(old)
        self.assertNotIn('made_in_app', mage('triggers', 'list', str(new)))

        dry = json.loads(mage('db', 'repoint', str(new), '--from', str(old), '--dry-run',
                              '--json'))
        self.assertEqual((dry['triggers'], dry['dry_run']), (1, True))
        self.assertNotIn('made_in_app', mage('triggers', 'list', str(new)))

        moved = mage('db', 'repoint', str(new), '--from', str(old))
        self.assertIn('Re-pointed 1 trigger(s)', moved)
        self.assertIn('made_in_app', mage('triggers', 'list', str(new)))

    def test_a_missing_project_is_refused(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        result = subprocess.run(
            [sys.executable, '-m', 'mage_ai.cli.main', 'db', 'repoint',
             os.path.join(directory, 'nope'), '--from', '/elsewhere'],
            cwd=directory, capture_output=True, text=True, timeout=300,
            env=dict(os.environ, MAGE_DATA_DIR=os.path.join(directory, 'data')),
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
