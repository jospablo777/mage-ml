"""
docs/guides/pipelines/retrain-on-drift.mdx as written: the page's blocks and monitor, taken
from the page, run as triggered runs; the second run's drift starts the retraining pipeline
with the variables the page shows, and a third failing run starts nothing.
"""
import contextlib
import io
import re
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import monitors
from mage_ai.orchestration.db.models.schedules import PipelineRun
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'retrain-on-drift.mdx')


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


class RetrainOnDriftTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        text = PAGE.read_text()
        code = page_blocks(text)
        self.assertEqual(set(code), {'load_orders.py', 'retrain.py', 'order_amounts.yaml'})
        suffix = self.faker.unique.random_int()
        scored, retraining = f'score_orders_{suffix}', f'retrain_orders_model_{suffix}'
        for name, kind, block_name in ((scored, 'data_loader', 'load_orders'),
                                       (retraining, 'custom', 'retrain')):
            pipeline = Pipeline.create(name, repo_path=self.repo_path)
            block = Block.create(f'{name}_{block_name}', kind, self.repo_path, pipeline=pipeline)
            Path(block.file_path).write_text(code[f'{block_name}.py'])
        load_uuid = f'{scored}_load_orders'
        monitor = (code['order_amounts.yaml']
                   .replace('pipeline: score_orders', f'pipeline: {scored}')
                   .replace('block: load_orders', f'block: {load_uuid}')
                   .replace('run_pipeline: retrain_orders_model', f'run_pipeline: {retraining}'))
        path = Path(self.repo_path, monitors.MONITORS_FOLDER, f'order_amounts_{suffix}.yaml')
        path.parent.mkdir(exist_ok=True)
        path.write_text(monitor)
        self.addCleanup(path.unlink, missing_ok=True)

        def run(**variables):
            done = run_in_process(trigger_pipeline(scored, variables=variables),
                                  log=lambda _line: None)
            block_run = next(b for b in done.block_runs if b.block_uuid == load_uuid)
            return done, block_run.metrics['monitors'][0]

        first, record = run()
        self.assertEqual(record['result'], 'hold')
        second, record = run(shift=2)
        summary = monitors.summary(record)
        started = record['on_fail']['pipeline_run_id']
        shown = re.search(r'```text\n(Monitor.*?)\n```', text, re.DOTALL).group(1)
        expected = (shown.replace('order_amounts', f'order_amounts_{suffix}')
                    .replace('retrain_orders_model', retraining)
                    .replace('run 1', f'run {first.id}').replace('run 3', f'run {started}'))
        for line in expected.splitlines():
            self.assertIn(line, summary)

        retrain_run = PipelineRun.query.filter(PipelineRun.id == started).first()
        variables = retrain_run.variables
        self.assertEqual(variables['failed_checks'], ['drift amount'])
        printed = io.StringIO()
        namespace = dict(custom=lambda function: function)
        exec(compile(code['retrain.py'].replace("if 'custom' not in globals():",
                                                'if False:'), 'retrain', 'exec'), namespace)
        with contextlib.redirect_stdout(printed):
            namespace['retrain'](**variables)
        line = re.search(r'```text\n(Retraining.*?)\n```', text, re.DOTALL).group(1)
        self.assertEqual(
            printed.getvalue().strip(),
            line.replace('order_amounts', f'order_amounts_{suffix}')
            .replace('run 2', f'run {second.id}'),
        )
        done = run_in_process(retrain_run, log=lambda _line: None)
        self.assertEqual(done.status, PipelineRun.PipelineRunStatus.COMPLETED)

        _, record = run()
        self.assertEqual(record['result'], 'fail')
        self.assertNotIn('on_fail', record)
