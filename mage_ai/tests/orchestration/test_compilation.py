import shutil
import textwrap
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import compilation
from mage_ai.tests.base_test import DBTestCase

TRANSFORM = '''
use mage::prelude::*;

fn transform(rows: LazyFrame) -> Result<LazyFrame> {
    Ok(rows.with_column((col("a") * lit(2)).alias("b")))
}
'''
TESTED = TRANSFORM + '''
fn test_rows(output: &DataFrame) -> Result<()> {
    ensure!(output.height() > 0, "no rows");
    Ok(())
}
'''
LOAD = '''
use mage::prelude::*;

fn load_data() -> Result<DataFrame> {
    Ok(df!("a" => [1i64, 2, 3])?)
}
'''


def built(pipeline, unit):
    unit.state = 'compiled'


class CompilationTest(DBTestCase):
    def setUp(self):
        super().setUp()
        compilation.base._compilations.clear()

    def pipeline(self, blocks):
        pipeline = Pipeline.create(self._testMethodName, repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        upstream = []
        for name, block_type, language, code in blocks:
            block = Block.create(f'{self._testMethodName}_{name}', block_type, self.repo_path,
                                 language=language)
            if code is not None:
                Path(block.file_path).write_text(textwrap.dedent(code))
            pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
            upstream = [block]
        return Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

    def names(self, units):
        prefix = f'{self._testMethodName}_'
        return [(u.kind, [b.removeprefix(prefix) for b in u.block_uuids]) for u in units]

    def test_units_follow_how_runs_plan_their_chains(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'rust', LOAD),
            ('tested', 'transformer', 'rust', TESTED),
            ('double', 'transformer', 'rust', TRANSFORM),
            ('again', 'transformer', 'rust', TRANSFORM),
            ('python', 'transformer', 'python', None),
        ])
        # A block with tests computes its output, so it ends the first chain.
        self.assertEqual(self.names(compilation.units_for(pipeline)), [
            ('python_check', ['python']),
            ('rust_chain', ['load', 'tested']),
            ('rust_chain', ['double', 'again']),
        ])
        summary = compilation.summary_for(pipeline)
        self.assertEqual(summary['languages'], ['python', 'rust'])
        self.assertEqual(summary['language_switches'], 1)
        self.assertTrue(summary['fusion'])

        pipeline.block_fusion = 'off'
        self.assertEqual(self.names(compilation.units_for(pipeline))[1:], [
            ('rust_block', [name]) for name in ('load', 'tested', 'double', 'again')
        ])

    def test_sql_blocks_are_not_compiled(self):
        pipeline = self.pipeline([
            ('sql', 'data_loader', 'sql', 'SELECT 1 AS a'),
            ('notes', 'markdown', 'markdown', '# Notes'),
        ])
        self.assertEqual(compilation.units_for(pipeline), [])
        self.assertEqual(compilation.start(pipeline).state, 'nothing')
        self.assertEqual(compilation.summary_for(pipeline)['languages'], ['sql'])

    def test_rust_chains_stay_in_one_environment(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'rust', LOAD),
            ('double', 'transformer', 'rust', TRANSFORM),
            ('again', 'transformer', 'rust', TRANSFORM),
        ])
        pipeline.environment = dict(rust='fast')
        prefix = f'{self._testMethodName}_'
        pipeline.get_block(f'{prefix}load').configuration = dict(rust_environment='default')
        self.assertEqual(self.names(compilation.units_for(pipeline)), [
            ('rust_block', ['load']),
            ('rust_chain', ['double', 'again']),
        ])

    def test_each_r_environment_the_blocks_use_is_prepared_once(self):
        pipeline = self.pipeline([
            ('fit', 'transformer', 'r', None),
            ('plot', 'transformer', 'r', None),
            ('report', 'transformer', 'r', None),
        ])
        prefix = f'{self._testMethodName}_'
        pipeline.get_block(f'{prefix}fit').configuration = dict(r_environment='models')
        pipeline.get_block(f'{prefix}report').configuration = dict(r_environment='Models')
        units = [u for u in compilation.units_for(pipeline) if u.kind == 'r_environment']
        self.assertEqual([(u.label, self.names([u])[0][1]) for u in units], [
            ('R environment and packages', ['plot']),
            ('R environment models and packages', ['fit', 'report']),
        ])

    def test_a_polyglot_pipeline_compiles_every_language(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'python', None),
            ('double', 'transformer', 'rust', TRANSFORM),
            ('again', 'transformer', 'rust', TRANSFORM),
            ('score', 'transformer', 'r', None),
            ('save', 'data_exporter', 'sql', 'SELECT * FROM {{ df_1 }}'),
        ])
        self.assertEqual(self.names(compilation.units_for(pipeline)), [
            ('python_check', ['load']),
            ('r_check', ['score']),
            ('rust_chain', ['double', 'again']),
            ('r_environment', ['score']),
        ])
        summary = compilation.summary_for(pipeline)
        self.assertEqual(summary['languages'], ['python', 'r', 'rust', 'sql'])
        self.assertEqual(summary['language_switches'], 3)
        self.assertEqual(summary['flow'], [
            dict(language='python', blocks=1), dict(language='rust', blocks=2),
            dict(language='r', blocks=1), dict(language='sql', blocks=1),
        ])

    def test_a_python_syntax_error_fails_with_the_block_and_line(self):
        pipeline = self.pipeline([
            ('good', 'data_loader', 'python', None),
            ('bad', 'transformer', 'python', '''
                from mage_ai.data_preparation.decorators import transformer

                @transformer
                def transform(df, *args, **kwargs):
                    return df[
            '''),
        ])
        result = compilation.start(pipeline, wait=True)
        self.assertEqual(result.state, 'failed')
        error = result.units[0].error
        self.assertIn(f'{self._testMethodName}_bad, line ', error)
        self.assertNotIn(f'{self._testMethodName}_good', error)

    def test_a_variable_with_the_name_of_an_input_fails_before_a_run(self):
        """The block failed when it was called, after every block before it."""
        pipeline = self.pipeline([
            ('load', 'data_loader', 'python', None),
            ('total', 'transformer', 'python', '''
                @transformer
                def total(sales, *args, **kwargs):
                    return sales
            '''),
        ])
        pipeline.variables = {'rate': 1}
        self.assertEqual(compilation.start(pipeline, wait=True).state, 'completed')
        compilation.base._compilations.clear()
        pipeline.variables = {'rate': 1, 'sales': 2026}
        result = compilation.start(pipeline, wait=True)
        self.assertEqual(result.state, 'failed')
        self.assertIn(f'{self._testMethodName}_total, line 3: `sales` is the parameter of '
                      'total() that receives an output', result.units[0].error)

    def test_a_python_block_without_its_decorator_is_a_warning(self):
        pipeline = self.pipeline([
            ('plain', 'transformer', 'python', '''
                def transform(df, *args, **kwargs):
                    return df
            '''),
        ])
        result = compilation.start(pipeline, wait=True)
        self.assertEqual(result.state, 'completed')
        self.assertEqual(result.units[0].state, 'checked')
        self.assertIn('no function decorated with @transformer', result.units[0].warnings[0])

    @unittest.skipUnless(shutil.which('Rscript'), 'needs R')
    def test_an_r_parse_error_fails_with_the_block(self):
        pipeline = self.pipeline([
            ('good', 'data_loader', 'r', None),
            ('bad', 'transformer', 'r', '''
                transform <- function(df_1, ...) {
                  dplyr::mutate(df_1, x = (1 + )
                }
            '''),
        ])
        unit = compilation.units_for(pipeline)[0]
        self.assertEqual(unit.kind, 'r_check')
        with self.assertRaises(compilation.CompileError) as raised:
            compilation.r_checks._check_r(pipeline, unit)
        message = str(raised.exception)
        self.assertIn(f'{self._testMethodName}_bad: line', message)
        self.assertIn('unexpected', message)
        self.assertNotIn(f'{self._testMethodName}_good', message)

    @unittest.skipUnless(shutil.which('cargo'), 'needs cargo')
    def test_compiling_builds_the_chains_and_then_reuses_them(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'rust', LOAD),
            ('double', 'transformer', 'rust', TRANSFORM),
        ])
        first = compilation.start(pipeline, wait=True)
        self.assertEqual(first.state, 'completed', [u.error for u in first.units])
        self.assertIn(first.units[0].state, ('compiled', 'cached'))
        again = compilation.start(pipeline, wait=True)
        self.assertEqual([u.state for u in again.units], ['cached'])
        report = again.to_dict()
        self.assertEqual((report['done'], report['total']), (1, 1))

    @unittest.skipUnless(shutil.which('cargo'), 'needs cargo')
    def test_a_block_that_does_not_compile_fails_its_unit_with_the_error(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'rust', LOAD),
            ('broken', 'transformer', 'rust', TRANSFORM.replace('lit(2)', 'lit(2')),
        ])
        result = compilation.start(pipeline, wait=True)
        self.assertEqual(result.state, 'failed')
        self.assertIn('does not compile', result.units[0].error)
        self.assertIn(f'{self._testMethodName}_broken.rs', result.units[0].error)

    def test_last_compiled_holds_until_the_code_changes(self):
        pipeline = self.pipeline([
            ('load', 'data_loader', 'rust', LOAD),
            ('double', 'transformer', 'rust', TRANSFORM),
        ])
        self.assertIsNone(compilation.last_compiled(pipeline))
        self.assertEqual(compilation.status(pipeline)['state'], 'none')
        with patch.object(compilation.jobs, '_compile_unit', built):
            compilation.start(pipeline, wait=True)
        last = compilation.last_compiled(pipeline)
        self.assertEqual((last['state'], last['up_to_date'], last['units']),
                         ('completed', True, 1))
        self.assertEqual(compilation.status(pipeline)['units'][0]['state'], 'compiled')

        # The record outlives the server.
        compilation.base._compilations.clear()
        self.assertEqual(compilation.status(pipeline)['state'], 'completed')

        block = pipeline.get_block(f'{self._testMethodName}_double')
        Path(block.file_path).write_text(TRANSFORM.replace('lit(2)', 'lit(3)'))
        self.assertFalse(compilation.last_compiled(pipeline)['up_to_date'])
        current = compilation.status(pipeline)
        self.assertEqual(current['state'], 'none')
        self.assertEqual(current['units'][0]['state'], 'pending')
        self.assertFalse(current['last_compiled']['up_to_date'])

    def test_a_compilation_that_ends_while_status_reads_is_never_completed_unrecorded(self):
        # The job saves its record, then turns completed. status() read the record before
        # the job's state: a job that ended between the two showed completed with no
        # last_compiled, and the editor read last_compiled['up_to_date'] from None.
        pipeline = self.pipeline([('load', 'data_loader', 'rust', LOAD)])
        gate = threading.Event()

        def waits(pipeline, unit):
            gate.wait(10)
            unit.state = 'compiled'

        from mage_ai.orchestration.compilation import records

        real_read = records._read_record

        def job_ends_meanwhile(pipeline):
            record = real_read(pipeline)
            gate.set()
            deadline = time.monotonic() + 10
            while compilation.latest(pipeline).state == 'running':
                if time.monotonic() > deadline:
                    raise AssertionError('the compilation did not end')
                time.sleep(0.01)
            return record

        with patch.object(compilation.jobs, '_compile_unit', waits):
            compilation.start(pipeline)
            # The last read before status() looks at the job's state: the one last_compiled()
            # makes when status() found no record. If status() ever passes its record on,
            # patch that read instead, or this test no longer reaches the race.
            with patch.object(records, '_read_record', job_ends_meanwhile):
                shown = compilation.status(pipeline)
        self.assertEqual(compilation.latest(pipeline).state, 'completed')
        self.assertNotEqual((shown['state'], shown['last_compiled']), ('completed', None))
        self.assertTrue(compilation.status(pipeline)['last_compiled']['up_to_date'])

    def test_a_failed_compilation_keeps_its_error_while_the_code_is_the_same(self):
        pipeline = self.pipeline([('load', 'data_loader', 'rust', LOAD)])

        def fails(pipeline, unit):
            raise RuntimeError('block load does not compile: expected `;`')

        with patch.object(compilation.jobs, '_compile_unit', fails):
            compilation.start(pipeline, wait=True)
        current = compilation.status(pipeline)
        self.assertEqual(current['state'], 'failed')
        self.assertIn('does not compile', current['units'][0]['error'])
        self.assertEqual(current['last_compiled']['state'], 'failed')
        self.assertFalse(current['last_compiled']['up_to_date'])

    def test_a_save_while_compiling_compiles_again_after(self):
        pipeline = self.pipeline([('load', 'data_loader', 'rust', LOAD)])
        release = threading.Event()

        def slow(pipeline, unit):
            release.wait(10)
            unit.state = 'compiled'

        with patch.object(compilation.jobs, '_compile_unit', slow), \
                patch.object(compilation.jobs, 'request') as request:
            running = compilation.start(pipeline)
            self.assertEqual(running.state, 'running')
            # The same code joins the running compilation.
            self.assertIs(compilation.start(pipeline), running)
            self.assertFalse(running.rerun)
            block = pipeline.get_block(f'{self._testMethodName}_load')
            Path(block.file_path).write_text(LOAD.replace('3]', '4]'))
            self.assertIs(compilation.start(pipeline), running)
            self.assertTrue(running.rerun)
            release.set()
            for _ in range(100):
                if running.state != 'running':
                    break
                time.sleep(0.05)
        self.assertEqual(running.state, 'completed')
        request.assert_called_once_with(pipeline.uuid, pipeline.repo_path)
        # The record is of the code it compiled, which has changed since.
        self.assertFalse(compilation.last_compiled(pipeline)['up_to_date'])

    def test_saves_in_a_row_compile_once(self):
        pipeline = self.pipeline([('load', 'data_loader', 'rust', LOAD)])
        with patch.object(compilation.jobs, 'DEBOUNCE_SECONDS', 0.2), \
                patch.object(compilation.jobs, 'start') as start:
            for _ in range(5):
                compilation.request_for(pipeline)
            time.sleep(0.6)
        self.assertEqual(start.call_count, 1)
        self.assertTrue(start.call_args.kwargs['automatic'])

    def test_saving_a_pipeline_of_sql_blocks_does_not_compile(self):
        pipeline = self.pipeline([('sql', 'data_loader', 'sql', 'SELECT 1 AS a')])
        with patch.object(compilation.jobs, 'request') as request:
            compilation.request_for(pipeline)
        request.assert_not_called()
        self.assertEqual(compilation.status(pipeline)['state'], 'nothing')

    def test_the_crates_compiling_adds_to_cargo_lock_do_not_outdate_it(self):
        from mage_ai.data_preparation.models.block.rust import workspace as ws

        pipeline = self.pipeline([('load', 'data_loader', 'rust', LOAD)])
        lock = ws.workspace_root(pipeline.repo_path) / 'Cargo.lock'
        lock.parent.mkdir(parents=True, exist_ok=True)
        lock.write_text('version = 4\n')
        self.addCleanup(lock.unlink, missing_ok=True)

        def adds_its_crate(pipeline, unit):
            # What cargo does on a block's first build.
            lock.write_text(
                'version = 4\n\n[[package]]\nname = "block_chain_ab12"\nversion = "0.1.0"\n',
            )
            unit.state = 'compiled'

        with patch.object(compilation.jobs, '_compile_unit', adds_its_crate):
            compilation.start(pipeline, wait=True)
        self.assertTrue(compilation.last_compiled(pipeline)['up_to_date'])

        # A new dependency is a change the blocks compile against.
        lock.write_text(lock.read_text() + '\n[[package]]\nname = "regex"\nversion = "1.11.0"\n'
                        'source = "registry+https://github.com/rust-lang/crates.io-index"\n')
        self.assertFalse(compilation.last_compiled(pipeline)['up_to_date'])

    def test_server_start_compiles_active_pipelines_that_are_not_compiled(self):
        from mage_ai.data_preparation.models.triggers import ScheduleStatus
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        active = self.pipeline([('load', 'data_loader', 'rust', LOAD)])
        PipelineSchedule.create(
            name='hourly', pipeline_uuid=active.uuid, repo_path=self.repo_path,
            schedule_type='time', schedule_interval='@hourly',
            status=ScheduleStatus.ACTIVE,
        )
        inactive = Pipeline.create(f'{self._testMethodName}_off', repo_path=self.repo_path)
        self.addCleanup(inactive.delete)
        PipelineSchedule.create(
            name='off', pipeline_uuid=inactive.uuid, repo_path=self.repo_path,
            schedule_type='time', schedule_interval='@hourly',
            status=ScheduleStatus.INACTIVE,
        )
        with patch.object(compilation.jobs, '_compile_unit', built):
            compilation.compile_active_pipelines(self.repo_path).join(30)
            self.assertTrue(compilation.last_compiled(active)['up_to_date'])
            self.assertIsNone(compilation.last_compiled(inactive))
            # A compiled pipeline is left alone the next time.
            with patch.object(compilation.jobs, 'start') as start:
                compilation.compile_active_pipelines(self.repo_path).join(30)
            start.assert_not_called()

        with patch.dict('os.environ', {'MAGE_COMPILE_ON_START': 'off'}):
            self.assertIsNone(compilation.compile_active_pipelines(self.repo_path))


IMPORTS = '''
import json
import pandas as pd
import missing_package_for_compile_test
from {project}.utils import helper

try:
    import optional_package_for_compile_test
except ImportError:
    optional_package_for_compile_test = None


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({{'a': [1]}})
'''


class ImportCheckTest(DBTestCase):
    """Compiling checks each Python block's imports in the environment it runs in."""

    def pipeline(self, configuration=None):
        pipeline = Pipeline.create(self._testMethodName, repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        block = Block.create(f'{self._testMethodName}_load', 'data_loader', self.repo_path,
                             language='python', configuration=configuration)
        Path(block.file_path).write_text(textwrap.dedent(
            IMPORTS.format(project=Path(self.repo_path).name)))
        pipeline.add_block(block)
        return Pipeline.get(pipeline.uuid, repo_path=self.repo_path), block.uuid

    def test_an_import_mageml_python_lacks_is_a_warning_and_the_rest_pass(self):
        pipeline, uuid = self.pipeline()
        warnings = compilation.python_checks._missing_imports(pipeline, [uuid])
        self.assertEqual(warnings, [
            f'{uuid} imports missing_package_for_compile_test, which MageML\'s Python does not '
            'have: install it in the project (requirements.txt).',
        ])

    def test_a_worker_without_the_module_names_the_one_that_has_it(self):
        from types import SimpleNamespace

        from mage_ai.data_preparation import environments

        def worker(alias, label):
            return SimpleNamespace(
                alias=alias, label=label, display_name=label, prepared=True,
                python_executable=Path(f'/envs/{alias}/bin/python'),
                relative_definition=lambda: f'python_workers/{alias}',
            )

        workers = dict(feast=worker('feast', 'Feast worker'),
                       inference=worker('inference', 'ML inference worker'))

        def absent(python, modules, repo_path):
            if python == '/envs/inference/bin/python':
                return []
            return [m for m in modules if m.endswith('_compile_test')]

        pipeline, uuid = self.pipeline(configuration=dict(python_worker='feast'))
        with patch.object(environments, 'named_workers', return_value=workers), \
                patch.object(compilation.python_checks, '_absent', side_effect=absent):
            warnings = compilation.python_checks._missing_imports(pipeline, [uuid])
        self.assertEqual(warnings, [
            f'{uuid} imports missing_package_for_compile_test, which Feast worker (feast) does '
            'not have; ML inference worker (inference) has it: add it to '
            'python_workers/feast/pyproject.toml and run uv lock or choose that worker for '
            'the block.',
        ])


class WorkerSwitchNamesTest(DBTestCase):
    def test_a_switch_between_workers_says_their_names(self):
        from mage_ai.data_preparation import environments

        folder = Path(self.repo_path, environments.WORKERS_DIR, 'feast')
        folder.mkdir(parents=True, exist_ok=True)
        self.addCleanup(shutil.rmtree, folder, True)
        folder.joinpath('pyproject.toml').write_text(
            '[project]\nname = "feast"\nversion = "0"\n\n'
            '[tool.mageml.worker]\nlabel = "Feast worker"\n'
        )
        pipeline = Pipeline.create(self._testMethodName, repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        load = Block.create(f'{self._testMethodName}_load', 'data_loader', self.repo_path,
                            language='python', configuration=dict(python_worker='feast'))
        pipeline.add_block(load)
        score = Block.create(f'{self._testMethodName}_score', 'transformer', self.repo_path,
                             language='python')
        pipeline.add_block(score, upstream_block_uuids=[load.uuid])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

        [finding] = [f for f in compilation.summary_for(pipeline)['findings']
                     if f['code'] == 'worker_switch']
        self.assertEqual(finding['reason'], (
            f"{load.uuid} runs in Feast worker and {score.uuid} in MageML's Python: the data "
            'moves between two processes.'
        ))
