"""
docs/guides/pipelines/promote-to-prod.mdx as written: the page's environments.yaml and
blocks in two projects, its commands through the CLI, the outputs and diff it shows, and the
roll back to the first version.
"""
import os
import re
import tempfile
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.tests.base_test import DBTestCase

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'promote-to-prod.mdx')


def code_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) ([\w.]+)\n(.*?)\n```', text, re.DOTALL)}


def commands(text):
    return [line for block in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
            for line in block.splitlines() if line.startswith('mage ')]


class PromoteToProdTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        text = PAGE.read_text()
        code = code_blocks(text)
        self.assertEqual(set(code), {'environments.yaml', 'load_totals.py', 'load_totals_v2.py'})
        steps = commands(text)
        self.assertEqual(steps[:2], ['mage init dev_shop', 'mage init prod_shop'])

        folder = tempfile.mkdtemp()
        dev, prod = os.path.join(folder, 'dev_shop'), os.path.join(folder, 'prod_shop')
        init_repo(dev)
        init_repo(prod)
        Path(dev, 'environments.yaml').write_text(code['environments.yaml'])
        pipeline = Pipeline.create('daily_totals', repo_path=dev)
        block = Block.create('load_totals', 'data_loader', dev, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(code['load_totals.py'])
        runner = CliRunner()

        def run(command, promotion_id=None):
            line = command.replace('dev_shop', dev).replace('prod_shop', prod)
            if promotion_id:
                line = line.replace('<id>', promotion_id)
            args = re.findall(r'"[^"]*"|\S+', line)[1:]
            result = runner.invoke(app, [a.strip('"') for a in args])
            self.assertEqual(result.exit_code, 0, f'{line}\n{result.output}')
            return result.output

        promote_first, list_, show, approve_first, promote_second, approve, rollback = [
            s for s in steps[2:] if s.startswith(('mage promote', 'mage promotions'))]
        out = run(promote_first)
        self.assertIn('daily_totals  pending  from dev_shop', out)
        self.assertIn('(3 added)', out)
        self.assertIn('Waits for an approval in prod', out)
        first_id = out.split()[0]
        self.assertIn(first_id, run(list_))
        shown = run(show, first_id)
        self.assertIn("+    return {'orders': 120, 'revenue': 3400.0}", shown)
        self.assertIn('applied', run(approve_first, first_id))
        prod_block = Path(prod, 'data_loaders', 'load_totals.py')
        self.assertEqual(prod_block.read_text(), code['load_totals.py'])

        Path(block.file_path).write_text(code['load_totals_v2.py'])
        out = run(promote_second)
        self.assertIn('(1 changed)', out)
        second_id = out.split()[0]
        diff = run(show, second_id)
        for line in re.search(r'```text\n(-    return .*?\n\+    return .*?)\n```', text,
                              re.DOTALL).group(1).splitlines():
            self.assertIn(line, diff)
        self.assertIn('applied', run(approve, second_id))
        self.assertEqual(prod_block.read_text(), code['load_totals_v2.py'])
        self.assertIn('rolled_back', run(rollback, second_id))
        self.assertEqual(prod_block.read_text(), code['load_totals.py'])
