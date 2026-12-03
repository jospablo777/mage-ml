"""
docs/guides/pipelines/approve-price-load.mdx as written: the page's blocks and approval,
taken from the page, in a triggered run; the run waits, `mage approvals` and `mage approve`
print what the page shows, the block then publishes, and a second decision is refused.
"""
import re
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import yaml

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.orchestration.test_approvals import step

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'approve-price-load.mdx')


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def shown(text, command):
    """The text block the page shows after the bash block that runs command."""
    return re.search(
        r'```bash\n' + re.escape(command) + r'\n```\n\n```text\n(.*?)\n```', text, re.DOTALL,
    ).group(1)


class ApprovePriceLoadTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        text = PAGE.read_text()
        code = page_blocks(text)
        self.assertEqual(set(code), {'load_prices.py', 'publish_prices.py', 'approval.yaml'})
        name = f'update_prices_{self.faker.unique.random_int()}'
        pipeline = Pipeline.create(name, repo_path=self.repo_path)
        load = Block.create(f'{name}_load_prices', 'data_loader', self.repo_path,
                            pipeline=pipeline)
        Path(load.file_path).write_text(code['load_prices.py'])
        publish = Block.create(
            f'{name}_publish_prices', 'data_exporter', self.repo_path, pipeline=pipeline,
            upstream_block_uuids=[load.uuid], configuration=yaml.safe_load(code['approval.yaml']),
        )
        Path(publish.file_path).write_text(code['publish_prices.py'])
        published = Path(self.repo_path, 'published_prices.csv')
        published.unlink(missing_ok=True)
        self.addCleanup(published.unlink, missing_ok=True)

        run = trigger_pipeline(name)
        step(run)
        waiting = next(b for b in run.block_runs if b.block_uuid == publish.uuid)
        self.assertEqual(waiting.status, BlockRun.BlockRunStatus.INITIAL)
        self.assertFalse(published.exists())

        cli = CliRunner()

        def mage(*args):
            with patch('mage_ai.cli.quality._approvals_setup', return_value=self.repo_path), \
                    patch('getpass.getuser', return_value='ana'):
                return cli.invoke(app, list(args))

        def page_line(command):
            return (shown(text, command)
                    .replace('update_prices', name)
                    .replace('block publish_prices', f'block {publish.uuid}')
                    .replace('run 1', f'run {run.id}')
                    .replace('Block run 2', f'Block run {waiting.id}')
                    .replace('2: ', f'{waiting.id}: ', 1))

        listed = mage('approvals', self.repo_path, '--pipeline', name).stdout.strip()
        expected = page_line('mage approvals prices_demo')
        stamp = r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00'
        self.assertRegex(listed, '^' + re.escape(expected).replace(
            re.escape('2026-12-03T10:00:12+00:00'), stamp) + '$')

        comment = 'checked against the supplier list'
        approved = mage('approve', self.repo_path, str(waiting.id), '--comment', comment)
        self.assertEqual(approved.exit_code, 0, approved.stdout)
        self.assertEqual(
            approved.stdout.strip(),
            page_line(f'mage approve prices_demo 2 --comment "{comment}"'),
        )

        step(run)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        self.assertEqual(len(pd.read_csv(published)), 3)
        self.assertIn('Published 3 prices', text)

        again = mage('approve', self.repo_path, str(waiting.id), '--reject')
        self.assertEqual(again.exit_code, 1)
        self.assertEqual(' '.join(again.stdout.split()),
                         page_line('mage approve prices_demo 2 --reject'))
        waiting.refresh()
        self.assertEqual(waiting.metrics['approval']['comment'], comment)
