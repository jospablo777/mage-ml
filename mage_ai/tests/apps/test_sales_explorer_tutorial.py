"""
docs/guides/pipelines/sales-explorer-app.mdx as written: the daily sales tutorial's project
and dataset, the page's app.yaml and app.py, the app run as Streamlit runs it (AppTest) with
the numbers the page shows, and its command through the CLI.
"""
import os
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.apps import data_apps
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.tests.apps.test_daily_sales_report_tutorial import code_blocks, commands
from mage_ai.tests.base_test import DBTestCase

PAGES = Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'


class SalesExplorerTutorialTest(DBTestCase):
    @unittest.skipUnless(data_apps.installed('streamlit'), 'streamlit is not installed')
    def test_the_tutorial_runs_as_written(self):
        from streamlit.testing.v1 import AppTest
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        report_page = code_blocks((PAGES / 'daily-sales-report.mdx').read_text())
        text = (PAGES / 'sales-explorer-app.mdx').read_text()
        code = code_blocks(text)
        self.assertEqual(set(code), {'app.yaml', 'app.py'})
        self.assertEqual(commands(text), ['mage apps shop sales_explorer'])

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        data_dir = patch.dict(os.environ, MAGE_DATA_DIR=os.path.join(folder, 'data'))
        data_dir.start()
        self.addCleanup(data_dir.stop)
        shop = os.path.join(folder, 'shop')
        init_repo(shop)
        pipeline = Pipeline.create('store_sales', repo_path=shop)
        block = Block.create('load_sales', 'data_loader', shop, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(report_page['load_sales.py'][0])
        Path(shop, 'datasets.yaml').write_text(report_page['datasets.yaml'][0])
        runner = CliRunner()
        ran = runner.invoke(app, ['run', shop, 'store_sales'])
        self.assertEqual(ran.exit_code, 0, ran.output)

        app_folder = Path(shop, 'apps', 'sales_explorer')
        app_folder.mkdir(parents=True)
        (app_folder / 'app.yaml').write_text(code['app.yaml'][0])
        (app_folder / 'app.py').write_text(code['app.py'][0])
        found = data_apps.load(shop, 'sales_explorer')
        self.assertEqual((found['framework'], found['role'], found['title']),
                         ('streamlit', 'viewer', 'Sales explorer'))

        # Step 2: the numbers the page says. AppTest makes the app file the process's
        # __main__ and leaves it: multiprocessing's spawn in a later test of this worker
        # then imported the deleted file.
        main = sys.modules['__main__']
        self.addCleanup(sys.modules.__setitem__, '__main__', main)
        with patch.dict(os.environ, MAGE_REPO_PATH=shop):
            explorer = AppTest.from_file(str(app_folder / 'app.py'), default_timeout=60).run()
            self.assertFalse(explorer.exception, explorer.exception)
            self.assertEqual(explorer.title[0].value, 'Sales explorer')
            self.assertEqual(explorer.metric[0].value, '525.50')
            explorer.multiselect[0].unselect('east').run()
            self.assertEqual(explorer.metric[0].value, '450.00')

        with patch('subprocess.call', return_value=0) as call:
            started = runner.invoke(app, ['apps', shop, 'sales_explorer'])
        self.assertEqual(started.exit_code, 0, started.output)
        self.assertIn('http://127.0.0.1:8600/', started.output)
        self.assertIn('mage_ai.apps.launch_streamlit', call.call_args.args[0])
        self.assertTrue(re.search(r'Revenue 525\.50', text))
