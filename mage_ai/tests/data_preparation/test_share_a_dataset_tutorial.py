"""
docs/guides/pipelines/share-a-dataset.mdx as written: the daily sales tutorial's project,
the page's shares.yaml, its commands through the CLI, and its read_sales.py run as Acme
would, with what the page says it prints; then revoked.
"""
import contextlib
import io
import os
import re
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.settings.repo import set_repo_path
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.data_preparation.test_delta_sharing import Server

PAGES = Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'


def named_blocks(text):
    return dict(re.findall(r'```(?:yaml|python) ([\w.]+)\n(.*?)\n```', text, re.DOTALL))


def commands(text):
    return [line for block in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
            for line in block.splitlines() if line.startswith('mage ')]


class ShareADatasetTutorialTest(DBTestCase):
    @unittest.skipUnless(__import__('importlib').util.find_spec('delta_sharing'),
                         'the delta-sharing client is not installed')
    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        report_page = named_blocks((PAGES / 'daily-sales-report.mdx').read_text())
        text = (PAGES / 'share-a-dataset.mdx').read_text()
        code = named_blocks(text)
        self.assertEqual(set(code), {'shares.yaml', 'read_sales.py'})
        steps = commands(text)
        self.assertEqual(steps, [
            'mage start shop', 'mage shares shop',
            'mage shares shop token partners acme --output acme.share',
            'mage shares shop revoke partners acme',
        ])

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        data_dir = patch.dict(os.environ, MAGE_DATA_DIR=os.path.join(folder, 'data'))
        data_dir.start()
        self.addCleanup(data_dir.stop)
        shop = os.path.join(folder, 'shop')
        init_repo(shop)
        self.addCleanup(set_repo_path, self.repo_path)
        set_repo_path(shop)
        pipeline = Pipeline.create('store_sales', repo_path=shop)
        block = Block.create('load_sales', 'data_loader', shop, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(re.search(
            r'```python load_sales.py\n(.*?)\n```',
            (PAGES / 'daily-sales-report.mdx').read_text(), re.DOTALL)[1] + '\n')
        Path(shop, 'datasets.yaml').write_text(report_page['datasets.yaml'] + '\n')
        runner = CliRunner()
        ran = runner.invoke(app, ['run', shop, 'store_sales'])
        self.assertEqual(ran.exit_code, 0, ran.output)

        # Step 1.
        Path(shop, 'shares.yaml').write_text(code['shares.yaml'] + '\n')
        server = Server()
        self.addCleanup(server.stop)

        def mage(line):
            args = line.replace(' shop', f' {shop}', 1).split()[1:]
            with patch('mage_ai.settings.server.MAGE_PUBLIC_HOST',
                       f'http://127.0.0.1:{server.port}'):
                result = runner.invoke(app, args)
            self.assertEqual(result.exit_code, 0, f'{line}\n{result.output}')
            return result.output

        listed = mage(steps[1])
        self.assertRegex(listed, r'sales\.store_sales  dataset store_sales  version \d+')
        self.assertIn('recipient acme: no token', listed)

        # Step 2, in the folder Acme reads from.
        cwd = os.getcwd()
        os.chdir(folder)
        self.addCleanup(os.chdir, cwd)
        mage(steps[2])
        self.assertTrue(Path(folder, 'acme.share').is_file())

        # Step 3.
        def read_sales():
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed):
                exec(compile(code['read_sales.py'], 'read_sales.py', 'exec'), {})
            return printed.getvalue()

        printed = read_sales()
        self.assertIn("['store_sales']", printed)
        totals = re.findall(r'^(\w+)\s+([\d.]+)$', printed, re.MULTILINE)
        self.assertEqual(totals, [('south', '250.0'), ('north', '200.0'), ('east', '75.5')])

        # Step 4.
        mage(steps[3])
        import requests

        with self.assertRaisesRegex(requests.HTTPError, '401'):
            read_sales()
