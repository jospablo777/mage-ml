"""
docs/guides/pipelines/run-timeline.mdx as written: the page's blocks, an approval that
waits, then `mage run-timeline`, the run page's title and the Prometheus lines in the form
the page shows; times are matched as times, since they differ per run.
"""
import re
import time
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import approvals
from mage_ai.orchestration.db.models.schedules import PipelineRun
from mage_ai.orchestration.run_timeline import short, timeline
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.orchestration.test_approvals import step

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'run-timeline.mdx')
TIME = r'\d+\.\d (?:s|min|h)'


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```python (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def text_after(text, marker):
    return re.search(re.escape(marker) + r'.*?```text\n(.*?)\n```', text, re.DOTALL).group(1)


def as_pattern(line, replacements):
    pattern = re.escape(line)
    for old, new in replacements:
        pattern = pattern.replace(re.escape(old), new)
    return re.sub(r'\d+\\\.\d\\ s', lambda _: TIME, pattern)


class RunTimelineTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app
        from mage_ai.server.run_metrics import RunMetricsCollector

        text = PAGE.read_text()
        code = page_blocks(text)
        self.assertEqual(set(code), {'load_prices.py', 'publish_prices.py'})
        name = f'nightly_prices_{self.faker.unique.random_int()}'
        pipeline = Pipeline.create(name, repo_path=self.repo_path)
        load = Block.create(f'{name}_load_prices', 'data_loader', self.repo_path,
                            pipeline=pipeline)
        Path(load.file_path).write_text(code['load_prices.py'])
        publish = Block.create(
            f'{name}_publish_prices', 'data_exporter', self.repo_path, pipeline=pipeline,
            upstream_block_uuids=[load.uuid], configuration=dict(approval=True),
        )
        Path(publish.file_path).write_text(code['publish_prices.py'])
        pipeline = Pipeline.get(name, repo_path=self.repo_path)
        pipeline.block_fusion = 'off'
        pipeline.save()

        from mage_ai.orchestration.triggers.api import trigger_pipeline

        run = trigger_pipeline(name)
        step(run)
        waiting = next(b for b in run.block_runs if b.block_uuid == publish.uuid)
        # Longer than the blocks run: the loader's measured time (1 s, three times that on
        # a slow runner) twice, and 3 s for the publisher, which runs after the approval.
        loaded = {b['block_uuid']: b for b in timeline(run, pipeline)['blocks']}[load.uuid]
        time.sleep(3 + 2 * loaded['running_seconds'])
        approvals.decide(waiting, 'approve', 'ana')
        step(run)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)

        record = timeline(run, pipeline)
        blocks = {b['block_uuid']: b for b in record['blocks']}
        self.assertGreaterEqual(blocks[load.uuid]['running_seconds'], 1.0)
        self.assertGreaterEqual(blocks[publish.uuid]['waiting_seconds'], 3)
        self.assertEqual(record['longest_wait_block'], publish.uuid)

        replacements = [('nightly_prices', name), ('publish_prices', publish.uuid),
                        ('load_prices', load.uuid), ('Run 1 ', f'Run {run.id} ')]
        title = text_after(text, 'the timeline\'s title states where the time went')
        totals = record['totals']
        self.assertIn('Blocks waited longer than they ran', title)
        self.assertGreater(totals['waiting_seconds'] + totals['queued_seconds'],
                           totals['running_seconds'])
        self.assertTrue(short(totals['running_seconds']))

        with patch('mage_ai.cli.quality._approvals_setup', return_value=self.repo_path):
            result = CliRunner().invoke(app, ['run-timeline', self.repo_path, str(run.id)])
        self.assertEqual(result.exit_code, 0, result.output)
        shown = text_after(text, 'mage run-timeline prices_demo 1').splitlines()
        printed = result.output.rstrip('\n').splitlines()
        self.assertEqual(len(printed), len(shown))
        self.assertRegex(printed[0], as_pattern(shown[0], replacements))
        self.assertEqual(printed[1].split(), shown[1].split())
        for page_line, line in zip(shown[2:], printed[2:]):
            page_fields = re.split(r'\s{2,}', page_line.strip())
            fields = re.split(r'\s{2,}', line.strip())
            self.assertEqual(fields[0], dict(replacements).get(page_fields[0], page_fields[0]))
            self.assertEqual(fields[1], page_fields[1])
            for value in fields[2:5]:
                self.assertRegex(value, f'^{TIME}$')
            self.assertEqual(fields[5:], page_fields[5:])

        lines = text_after(text, "grep 'mage_block_run_run_seconds").splitlines()
        samples = {
            (s.labels['quantile']): s.value
            for family in RunMetricsCollector().collect()
            if family.name == 'mage_block_run_run_seconds'
            for s in family.samples
            if s.labels['pipeline'] == name and s.labels['block'] == load.uuid
        }
        self.assertEqual(sorted(samples),
                         sorted(re.search(r'quantile="([^"]+)"', line).group(1)
                                for line in lines))
        self.assertGreaterEqual(samples['0.5'], 1.0)
