"""
docs/guides/pipelines/daily-sales-report.mdx as written: the page's block, datasets.yaml
and report in a new project, its commands through the CLI, and the render's output.
"""
import os
import re
import shutil
import tempfile
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.apps import reports
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.tests.base_test import DBTestCase

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'daily-sales-report.mdx')


def code_blocks(text):
    found = {}
    for name, code in re.findall(r'```(?:yaml|python) ([\w.]+)\n(.*?)\n```', text, re.DOTALL):
        found.setdefault(name, []).append(code + '\n')
    return found


def commands(text):
    return [line for block in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
            for line in block.splitlines() if line.startswith('mage ')]


class DailySalesReportTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        text = PAGE.read_text()
        code = code_blocks(text)
        self.assertEqual(set(code), {'load_sales.py', 'datasets.yaml', 'report.yaml',
                                     'report.py'})
        steps = commands(text)
        self.assertEqual(steps, ['mage init shop', 'mage run shop store_sales',
                                 'mage reports shop daily_sales --render'])

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        # The project's metadata.yaml says ~/.mage_data: block outputs go to a test folder.
        data_dir = patch.dict(os.environ, MAGE_DATA_DIR=os.path.join(folder, 'data'))
        data_dir.start()
        self.addCleanup(data_dir.stop)
        shop = os.path.join(folder, 'shop')
        init_repo(shop)
        pipeline = Pipeline.create('store_sales', repo_path=shop)
        block = Block.create('load_sales', 'data_loader', shop, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(code['load_sales.py'][0])
        Path(shop, 'datasets.yaml').write_text(code['datasets.yaml'][0])
        runner = CliRunner()

        def run(line):
            args = line.replace(' shop ', f' {shop} ').split()[1:]
            result = runner.invoke(app, args)
            self.assertEqual(result.exit_code, 0, f'{line}\n{result.output}')
            return result.output

        run(steps[1])

        report = Path(shop, 'reports', 'daily_sales')
        report.mkdir(parents=True)
        (report / 'report.yaml').write_text(code['report.yaml'][0])
        (report / 'report.py').write_text(code['report.py'][0])
        output = run(steps[2])
        self.assertIn('succeeded  mage reports', output)
        html = Path(output.strip().splitlines()[-1]).read_text()
        self.assertIn('<title>Daily sales</title>', html)
        self.assertIn('Total revenue: 525.50', html)
        # The table, south first.
        cells = re.findall(r'<th>(north|south|east)</th>', html)
        self.assertEqual(cells, ['south', 'north', 'east'])

        # Step 5: a schedule and the pipeline.
        (report / 'report.yaml').write_text(code['report.yaml'][1])
        found = reports.load(shop, 'daily_sales')
        self.assertEqual((found['schedule'], found['after']), ('0 7 * * *', ['store_sales']))
        self.assertEqual(reports.after_pipeline(shop, 'store_sales'), ['daily_sales'])
        self.assertEqual(yaml.safe_load(code['report.yaml'][1])['kind'], 'python')
