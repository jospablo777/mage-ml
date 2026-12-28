"""
`mage run` on a real project, as a person runs it: one block with --block-uuid, variables
the pipeline does not have, and the outputs a run leaves.
"""
import textwrap
from pathlib import Path
from unittest.mock import patch

from typer.testing import CliRunner

from mage_ai.cli import main
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
@data_loader
def load(*args, **kwargs):
    print('Loading 3 rows.')
    return {'rows': 3, 'year': kwargs.get('census_year')}
'''
SHAPE = '''
@transformer
def shape(data, *args, **kwargs):
    print('Months that we fill: October 2025.')
    kwargs['logger'].warning('A price is missing')
    if kwargs.get('undeclared') == 'fail':
        raise ValueError('no prices')
    return data


@test
def test_rows(output, *args):
    assert output['rows'] == 3
'''


class RunOnRealProjectTest(DBTestCase):
    def setUp(self):
        super().setUp()
        name = self.faker.unique.name()
        self.pipeline = Pipeline.create(name, repo_path=self.repo_path)
        self.addCleanup(self.pipeline.delete)
        upstream = []
        for kind, code in (('data_loader', LOAD), ('transformer', SHAPE)):
            block = Block.create(f'{self.pipeline.uuid}_{kind}', kind, self.repo_path,
                                 pipeline=self.pipeline, upstream_block_uuids=upstream)
            Path(block.file_path).write_text(textwrap.dedent(code))
            upstream = [block.uuid]
        self.shape = block.uuid
        self.settings()

    def settings(self, **values):
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        self.pipeline.variables = {'census_year': 2024}
        for key, value in values.items():
            setattr(self.pipeline, key, value)
        self.pipeline.save()
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)

    def mage_run(self, *options):
        return CliRunner().invoke(
            main.app, ['run', self.repo_path, self.pipeline.uuid, *options])

    def outputs(self, partition=''):
        folder = Path(self.pipeline.variable_manager.pipeline_path(self.pipeline.uuid),
                      '.variables', partition)
        return sorted(p.name for p in folder.glob(f'{self.pipeline.uuid}_*'))

    def test_one_block_prints_the_lines_of_a_whole_run(self):
        # It printed JSON records with the block's output inside them (F-46).
        self.assertEqual(self.mage_run().exit_code, 0)
        result = self.mage_run('--block-uuid', self.shape)
        self.assertEqual(result.exit_code, 0, result.output)
        lines = result.output.splitlines()
        self.assertEqual(lines[0], f'[1/1] {self.shape}')
        self.assertIn('Months that we fill: October 2025.', lines)
        self.assertIn(f'{self.shape}: 1/1 tests passed.', lines)
        self.assertRegex(result.output, rf'\[1/1\] {self.shape} done in .*, 1/1 tests passed')
        self.assertNotIn('"message"', result.output)

    def test_one_block_that_fails_exits_with_1(self):
        self.assertEqual(self.mage_run().exit_code, 0)
        result = self.mage_run('--block-uuid', self.shape, '--var', 'undeclared=fail')
        self.assertEqual(result.exit_code, 1, result.output)
        self.assertIn(f'[1/1] {self.shape} failed after', result.output)
        self.assertEqual(result.output.count('ValueError: no prices'), 1, result.output)

    def test_a_block_the_stages_cannot_hold_prints_plain_lines_too(self):
        self.assertEqual(self.mage_run().exit_code, 0)
        with patch('mage_ai.orchestration.fusion.block_runs_here', return_value=False):
            result = self.mage_run('--block-uuid', self.shape)
            failed = self.mage_run('--block-uuid', self.shape, '--var', 'undeclared=fail')
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('Months that we fill: October 2025.', result.output.splitlines())
        self.assertIn('[WARNING] A price is missing', result.output.splitlines())
        self.assertNotIn('"message"', result.output)
        self.assertEqual(failed.exit_code, 1)
        self.assertNotIn('"message"', failed.output)

    def test_a_block_that_is_not_in_the_pipeline_is_named(self):
        # An AttributeError of MageML's own code.
        result = self.mage_run('--block-uuid', 'shapes')
        self.assertEqual(result.exit_code, 2, result.output)
        self.assertIn(f'Pipeline {self.pipeline.uuid} has no block shapes.', result.output)
        self.assertIn(self.shape, result.output)

    def test_a_variable_the_pipeline_does_not_have_gets_a_warning(self):
        # The run used the default, and ended well (F-45).
        result = self.mage_run('--var', 'census_years=2025', '--var', 'undeclared=ok')
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('has no variable census_years, and its blocks do not read it. '
                      'Did you mean census_year?', result.output)
        self.assertNotIn('undeclared', result.output)
        self.assertNotIn('has no variable',
                         self.mage_run('--var', 'census_year=2025', '--runtime-vars',
                                       '{"execution_date": "2026-01-31"}').output)

    def test_large_outputs_are_reported_with_how_to_remove_them(self):
        # 4.5 GB in a hidden folder of the home, and no word about it (F-48).
        self.assertNotIn('The outputs of this run', self.mage_run().output)
        with patch.object(main, 'LARGE_OUTPUTS_BYTES', 1):
            result = self.mage_run()
        self.assertIn('The outputs of this run take 0.0 GB in ', result.output)
        self.assertIn('--clean-after-success, or set clean_after_success: true', result.output)
        self.assertEqual(len(self.outputs()), 2)

    def test_clean_after_success_of_the_pipeline(self):
        self.settings(clean_after_success=True)
        self.assertIn('clean_after_success: true', Path(self.pipeline.config_path).read_text())
        self.assertIn('Removed the outputs the run stored', self.mage_run().output)
        self.assertEqual(self.outputs(), [])
        self.mage_run('--no-clean-after-success')
        self.assertEqual(len(self.outputs()), 2)

    def test_clean_after_success_in_triggered_runs(self):
        run = run_in_process(trigger_pipeline(self.pipeline.uuid), log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        self.assertEqual(len(self.outputs(run.execution_partition)), 2)
        self.settings(clean_after_success=True)
        run = run_in_process(trigger_pipeline(self.pipeline.uuid), log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        self.assertEqual(self.outputs(run.execution_partition), [])
