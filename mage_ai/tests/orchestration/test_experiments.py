"""
Experiments: MLflow runs a block starts carry the Mage run's tags, the block run records
them with their metrics and registered model versions, and two pipeline runs compare by
their MLflow metrics.
"""
import textwrap
import tomllib
import unittest
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import experiments, run_records
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.shared.tracking_utils import use_temporary_mlflow

try:
    import mlflow
except ImportError:  # pragma: no cover
    mlflow = None

TRAIN = '''
import mlflow
import pandas as pd


class Scaler(mlflow.pyfunc.PythonModel):
    def predict(self, context, model_input, params=None):
        return model_input


@transformer
def train(*args, **kwargs):
    rate = float(kwargs.get('rate', 0.1))
    mlflow.set_experiment('churn')
    with mlflow.start_run(run_name='train'):
        mlflow.log_param('rate', rate)
        mlflow.log_metric('auc', 0.5 + rate)
        mlflow.pyfunc.log_model(
            name='model', python_model=Scaler(), registered_model_name='churn_model',
            pip_requirements=['pandas'],
        )
    return pd.DataFrame({'rate': [rate]})
'''


class BlockContextTest(unittest.TestCase):
    def test_contexts_closing_out_of_order_leave_no_tags_behind(self):
        # Parallel stages of mage run closed their contexts out of order and left a
        # finished block's tags in the environment for everything after.
        import os
        import threading

        a_entered, b_entered, a_closed = threading.Event(), threading.Event(), threading.Event()

        def block_a():
            with experiments.block_context(dict(block_uuid='a')):
                a_entered.set()
                b_entered.wait(5)
            a_closed.set()

        def block_b():
            a_entered.wait(5)
            with experiments.block_context(dict(block_uuid='b')):
                b_entered.set()
                a_closed.wait(5)
                self.assertIn('"b"', os.environ[experiments.ENV_TAGS])

        os.environ.pop(experiments.ENV_TAGS, None)
        threads = [threading.Thread(target=block_a), threading.Thread(target=block_b)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertNotIn(experiments.ENV_TAGS, os.environ)
        self.assertEqual(experiments.current_tags(), {})


@unittest.skipIf(mlflow is None, 'MLflow is not installed')
class ExperimentsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        use_temporary_mlflow(self, experiments=['churn'])
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(
            f'{self.pipeline.uuid}_train', 'transformer', self.repo_path, pipeline=self.pipeline,
        )
        Path(block.file_path).write_text(textwrap.dedent(TRAIN))
        self.block_uuid = block.uuid

    def run_pipeline(self, **variables):
        run = trigger_pipeline(self.pipeline.uuid, variables=variables)
        return run_in_process(run, log=lambda _line: None)

    def test_a_block_run_records_the_mlflow_runs_it_started(self):
        run = self.run_pipeline(rate=0.25)
        block_run = next(b for b in run.block_runs if b.block_uuid == self.block_uuid)
        recorded = block_run.metrics['mlflow']

        self.assertEqual(len(recorded['runs']), 1)
        tracked = recorded['runs'][0]
        self.assertEqual(tracked['run_name'], 'train')
        self.assertEqual(tracked['metrics'], {'auc': 0.75})
        self.assertEqual(tracked['params'], 1)
        self.assertEqual(tracked['model_versions'], [dict(name='churn_model', version='1')])

        tags = mlflow.get_run(tracked['run_id']).data.tags
        self.assertEqual(tags['mage.pipeline_uuid'], self.pipeline.uuid)
        self.assertEqual(tags['mage.pipeline_run_id'], str(run.id))
        self.assertEqual(tags['mage.block_run_id'], str(block_run.id))
        self.assertEqual(tags['mage.block_uuid'], self.block_uuid)
        self.assertEqual(
            tags['mage.code_digest'], run_records.manifest(self.pipeline, run.id)['code']['digest'],
        )

    def test_runs_of_another_project_with_the_same_block_run_id_are_not_recorded(self):
        """
        Block run ids repeat across MageML databases sharing a tracking server: the lookup by
        block_run_id alone recorded another project's runs and checked its models (I-1087).
        """
        for block_run_id in range(1, 6):
            with mlflow.start_run(run_name='other project') as other:
                mlflow.set_tags({'mage.project': 'other', 'mage.block_run_id': str(block_run_id),
                                 'mage.execution_partition': '9/20200101T000000_000000'})
                mlflow.log_metric('auc', 0.1)
            self.assertTrue(other.info.run_id)

        run = self.run_pipeline(rate=0.25)

        block_run = next(b for b in run.block_runs if b.block_uuid == self.block_uuid)
        names = [r['run_name'] for r in block_run.metrics['mlflow']['runs']]
        self.assertEqual(names, ['train'], 'only the MLflow run this block run started')

    def test_two_runs_compare_by_their_mlflow_metrics(self):
        first = self.run_pipeline(rate=0.1)
        second = self.run_pipeline(rate=0.3)

        comparison = run_records.compare(self.pipeline, first, second)

        block = next(o for o in comparison['outputs'] if o['block_uuid'] == self.block_uuid)
        self.assertEqual(block['metrics'], {'auc': [0.6, 0.8]})
        self.assertIn('MLflow metric auc: 0.6 -> 0.8', run_records.format_comparison(comparison))

    def test_runs_outside_a_block_get_no_mage_tags(self):
        with experiments.block_context(dict(block_run_id=7)):
            self.assertEqual(experiments.current_tags(), {'mage.block_run_id': '7'})
        self.assertEqual(experiments.current_tags(), {})
        with mlflow.start_run() as outside:
            pass
        self.assertNotIn('mage.block_run_id', mlflow.get_run(outside.info.run_id).data.tags)

    def test_a_cli_run_tags_the_mlflow_runs_its_blocks_start(self):
        # mage run with fusion skipped the tracking of scheduled runs: no mage.* tags (I-103).
        from mage_ai.data_preparation.executors.pipeline_executor import (
            PipelineExecutor,
        )
        from mage_ai.orchestration import fusion

        self.assertTrue(fusion.stages_apply_to_cli(self.pipeline))
        PipelineExecutor(self.pipeline, execution_partition='cli_1').execute(
            global_vars=dict(rate=0.2), update_status=False,
        )
        runs = mlflow.search_runs(experiment_names=['churn'], output_format='list')
        self.assertEqual(len(runs), 1)
        tags = runs[0].data.tags
        self.assertEqual(tags['mage.pipeline_uuid'], self.pipeline.uuid)
        self.assertEqual(tags['mage.block_uuid'], self.block_uuid)
        self.assertEqual(tags['mage.execution_partition'], 'cli_1')
        self.assertEqual(tags['mage.code_digest'], run_records.code_digest(self.pipeline))
        self.assertEqual(len(tags['mage.cli_run_id']), 16)

    def test_mlflow_finds_the_provider_through_the_package_entry_point(self):
        pyproject = Path(__file__).resolve().parents[3] / 'pyproject.toml'
        entry_points = tomllib.loads(pyproject.read_text())['project']['entry-points']
        target = entry_points['mlflow.run_context_provider']['mage']
        module, name = target.split(':')
        self.assertEqual(getattr(__import__(module, fromlist=[name]), name).__name__, name)

    def test_a_password_in_the_tracking_uri_is_not_recorded(self):
        self.assertEqual(
            experiments._safe_uri('https://user:secret@mlflow.example.com:5000/path'),
            'https://user@mlflow.example.com:5000/path',
        )
