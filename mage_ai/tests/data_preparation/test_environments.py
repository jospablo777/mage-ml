"""
Pipeline environments: a pipeline's Python blocks run in a virtual environment with the
packages its requirements file lists. Builds with uv, from its cache when it has the
packages; skipped where uv is not installed.
"""
import asyncio
import importlib.metadata
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import psutil

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import sys

import pandas as pd
import six

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def load(**kwargs):
    print('loading with six', six.__version__)
    return pd.DataFrame({
        'id': pd.Series([1, 2, None], dtype='Int64'),
        'six': six.__version__,
        'python': sys.executable,
        'rows': kwargs.get('rows'),
    })


@test
def has_rows(output, *args):
    assert len(output) == 3
'''

TRANSFORM = '''
@transformer
def transform(frame, *args, **kwargs):
    frame['doubled'] = frame['id'] * 2
    return frame
'''


HANGING_BUILD = '''
import subprocess, sys, time
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
open(sys.argv[1], 'w').write(str(child.pid))
print('resolving', flush=True)
time.sleep(60)
'''


class BuildCommandTest(unittest.TestCase):
    def test_a_build_command_that_stalls_is_stopped_with_its_children(self):
        """
        The timeout started only once the command closed its output, so a uv install that
        stalled on the network kept the run waiting; a timeout left uv's children running.
        """
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        pid_file = Path(directory, 'child.pid')
        started = time.monotonic()
        with patch.object(environments.builds, 'BUILD_TIMEOUT_SECONDS', 2):
            with self.assertRaisesRegex(
                environments.PipelineEnvironmentError, 'longer than 2 seconds',
            ):
                environments.builds._run(
                    [sys.executable, '-c', HANGING_BUILD, str(pid_file)], log=lambda _line: None,
                )
        self.assertLess(time.monotonic() - started, 30)

        child = int(pid_file.read_text())
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                if psutil.Process(child).status() == psutil.STATUS_ZOMBIE:
                    break
            except psutil.NoSuchProcess:
                break
            time.sleep(0.1)
        else:
            psutil.Process(child).kill()
            self.fail('The build command\'s child process kept running.')


@unittest.skipIf(shutil.which('uv') is None, 'uv is not installed')
class PipelineEnvironmentTest(DBTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cache = tempfile.mkdtemp()
        cls.patcher = patch.dict('os.environ', {environments.ENVIRONMENTS_DIR_ENV: cls.cache})
        cls.patcher.start()

    @classmethod
    def tearDownClass(cls):
        cls.patcher.stop()
        shutil.rmtree(cls.cache, ignore_errors=True)
        super().tearDownClass()

    def pipeline_with_environment(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        # Mage has six 1.17.0.
        Path(pipeline.dir_path, 'requirements.txt').write_text('six==1.16.0\n')
        pipeline.environment = dict(requirements='requirements.txt')
        pipeline.save()
        load = Block.create(
            f'{pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=pipeline,
        )
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        transform = Block.create(
            f'{pipeline.uuid}_transform', 'transformer', self.repo_path, pipeline=pipeline,
            upstream_block_uuids=[load.uuid],
        )
        Path(transform.file_path).write_text(textwrap.dedent(TRANSFORM))
        return Pipeline.get(pipeline.uuid, repo_path=self.repo_path), load.uuid, transform.uuid

    def test_blocks_run_with_the_environments_packages_and_pass_frames(self):
        pipeline, load, transform = self.pipeline_with_environment()
        environment = environments.pipeline_environment(pipeline)
        self.assertIn('six==1.16.0', environment.requirements)
        self.assertTrue(any(p.startswith('pandas==') for p in environment.pins))

        pipeline.get_block(load).execute_sync(global_vars=dict(rows=3))
        pipeline.get_block(transform).execute_sync()

        manager = pipeline.variable_manager
        frame = manager.get_variable(pipeline.uuid, transform, 'output_0')
        self.assertIsInstance(frame, pd.DataFrame)
        self.assertEqual(frame['six'].tolist(), ['1.16.0'] * 3)
        self.assertTrue(frame['python'][0].startswith(self.cache))
        self.assertEqual(str(frame['id'].dtype), 'Int64')
        self.assertEqual(frame['doubled'].tolist()[:2], [2, 4])
        self.assertEqual(frame['rows'].tolist(), [3, 3, 3])
        self.assertTrue((environment.directory / environments.MARKER).is_file())

    def test_a_block_runs_from_the_engines_job_worker(self):
        """The job worker's MAGE_WORKER_REQUEST_FD names its own descriptor, not ours."""
        pipeline, load, _ = self.pipeline_with_environment()
        with patch.dict('os.environ', {'MAGE_WORKER_REQUEST_FD': '4'}):
            pipeline.get_block(load).execute_sync(global_vars=dict(rows=3))
        frame = pipeline.variable_manager.get_variable(pipeline.uuid, load, 'output_0')
        self.assertEqual(frame['six'].tolist(), ['1.16.0'] * 3)

    def test_the_environment_is_built_once_and_reused(self):
        pipeline, _, _ = self.pipeline_with_environment()
        environment = environments.pipeline_environment(pipeline)
        first = environments.ensure(environment)
        with patch.object(environments.builds, '_build') as build:
            self.assertEqual(environments.ensure(environment), first)
        build.assert_not_called()

    def test_a_failing_block_reports_its_error_and_traceback(self):
        pipeline, load, _ = self.pipeline_with_environment()
        block = pipeline.get_block(load)
        Path(block.file_path).write_text(textwrap.dedent('''
            @data_loader
            def load(**kwargs):
                raise ValueError('nothing to load')
        '''))
        block = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(load)
        with self.assertRaises(Exception) as caught:
            block.execute_sync()
        self.assertIn('nothing to load', str(caught.exception))

    def test_a_missing_requirements_file_is_explained(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        pipeline.environment = dict(requirements='missing.txt')
        pipeline.save()
        with self.assertRaises(environments.PipelineEnvironmentError) as caught:
            environments.pipeline_environment(
                Pipeline.get(pipeline.uuid, repo_path=self.repo_path),
            )
        self.assertIn('missing.txt', str(caught.exception))

    def test_a_triggered_run_completes_with_its_blocks_in_the_environment(self):
        from mage_ai.orchestration import pipeline_scheduler_original
        from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
        from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        pipeline, load, transform = self.pipeline_with_environment()
        run = trigger_pipeline(pipeline.uuid, variables=dict(rows=3))
        job_manager = pipeline_scheduler_original.get_job_manager()
        pending = []

        def add_job(job_type, uid, target, *args, **kwargs):
            pending.append((target, args, kwargs))

        with patch.object(job_manager, 'add_job', side_effect=add_job), \
                patch.object(job_manager, 'has_block_run_job', return_value=True):
            for _ in range(10):
                run.refresh()
                scheduler = PipelineScheduler(run)
                if run.status == PipelineRun.PipelineRunStatus.INITIAL:
                    scheduler.start(should_schedule=False)
                scheduler.schedule()
                run.refresh()
                if run.status not in (
                    PipelineRun.PipelineRunStatus.INITIAL, PipelineRun.PipelineRunStatus.RUNNING,
                ):
                    break
                while pending:
                    target, args, kwargs = pending.pop(0)
                    target(*args, **kwargs)

        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        statuses = {b.block_uuid: b.status for b in BlockRun.query.filter(
            BlockRun.pipeline_run_id == run.id,
        )}
        self.assertEqual(set(statuses.values()), {BlockRun.BlockRunStatus.COMPLETED})
        frame = pipeline.variable_manager.get_variable(
            pipeline.uuid, transform, 'output_0', partition=run.execution_partition,
        )
        self.assertEqual(frame['six'].tolist(), ['1.16.0'] * 3)

    def test_an_export_pins_the_environments_packages_and_python(self):
        from mage_ai.pipeline_services import export

        pipeline, _, _ = self.pipeline_with_environment()
        captured = export.capture(self.repo_path, [pipeline.uuid])

        self.assertEqual(captured.requirements['six'], '1.16.0')
        self.assertIn('pandas', captured.requirements)
        self.assertTrue(any('pipeline environment' in note for note in captured.notes))

    def test_an_export_refuses_pipelines_in_different_environments(self):
        from mage_ai.pipeline_services import export

        pipeline, _, _ = self.pipeline_with_environment()
        plain = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        Block.create(f'{plain.uuid}_load', 'data_loader', self.repo_path, pipeline=plain)

        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [pipeline.uuid, plain.uuid])

        problems = '\n'.join(caught.exception.problems)
        self.assertIn('different Python environments', problems)
        self.assertIn(f"{plain.uuid} (Mage's packages)", problems)

    def test_a_dynamic_block_is_refused_with_the_reason(self):
        pipeline, load, _ = self.pipeline_with_environment()
        block = pipeline.get_block(load)
        block.configuration = dict(dynamic=True)

        with self.assertRaises(environments.PipelineEnvironmentError) as caught:
            block.execute_sync(global_vars=dict(rows=3))

        self.assertIn('dynamic or replicated', str(caught.exception))

    def test_the_settings_page_saves_an_environment_and_clears_an_empty_one(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)

        asyncio.run(pipeline.update(dict(
            environment=dict(requirements=' requirements.txt ', python=''),
        )))
        reloaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual(reloaded.environment, dict(requirements='requirements.txt'))

        asyncio.run(reloaded.update(dict(environment=dict(requirements='', python=''))))
        reloaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertIsNone(reloaded.environment)
        self.assertNotIn('environment', Path(reloaded.config_path).read_text())


WORKER_LOAD = '''
import sys

import pandas as pd
import six


@data_loader
def load(**kwargs):
    return pd.DataFrame({'six': [six.__version__], 'python': [sys.executable]})
'''

WORKER_TRANSFORM = '''
import sys

import six


@transformer
def transform(frame, *args, **kwargs):
    frame['next_six'] = six.__version__
    frame['next_python'] = sys.executable
    return frame
'''


@unittest.skipUnless(shutil.which('uv'), 'needs uv')
class NamedWorkerTest(DBTestCase):
    """
    Python workers: uv projects in python_workers/<name>/ that blocks select. A worker is
    prepared from its lock before runs use it; frames cross between workers as Arrow.
    """

    def setUp(self):
        super().setUp()
        # Each test prepares into its own folder: a test that expects an unprepared
        # worker fails after another test prepared the same lock.
        self.cache = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.cache, True)
        patcher = patch.dict('os.environ', {environments.ENVIRONMENTS_DIR_ENV: self.cache})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_hidden_folder_is_not_a_worker(self):
        # Adding a worker copies it to .<name>.<pid>.new first; a scan that listed that
        # folder read it after it moved and the workers page failed (I-634).
        self.worker('visible', lock=False)
        staging = self.worker('.visible.123.new', lock=False)
        self.assertTrue(staging.joinpath('pyproject.toml').is_file())
        self.assertEqual(list(environments.named_workers(self.repo_path)), ['visible'])

    def worker(self, name='legacy', dependencies=None, lock=True):
        import importlib.metadata
        import subprocess

        folder = Path(self.repo_path, environments.WORKERS_DIR, name)
        folder.mkdir(parents=True, exist_ok=True)
        self.addCleanup(shutil.rmtree, folder, True)
        # Mage has six 1.17.0; the frame packages at Mage's versions, from uv's cache.
        dependencies = dependencies or [
            'six==1.16.0',
            f'pandas=={importlib.metadata.version("pandas")}',
            f'pyarrow=={importlib.metadata.version("pyarrow")}',
        ]
        folder.joinpath('pyproject.toml').write_text(textwrap.dedent(f'''
            [project]
            name = "{name}"
            version = "0"
            requires-python = ">=3.12"
            dependencies = {dependencies!r}
        ''').replace("'", '"'))
        if lock:
            subprocess.run(['uv', 'lock', '--project', str(folder)], check=True,
                           capture_output=True)
        return folder

    def pipeline(self, environment=None, load_worker=None, transform_worker=None):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        if environment:
            pipeline.environment = environment
            pipeline.save()
        load = Block.create(
            f'{pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=pipeline,
            configuration=dict(python_worker=load_worker) if load_worker else None,
        )
        Path(load.file_path).write_text(textwrap.dedent(WORKER_LOAD))
        transform = Block.create(
            f'{pipeline.uuid}_transform', 'transformer', self.repo_path, pipeline=pipeline,
            upstream_block_uuids=[load.uuid],
            configuration=dict(python_worker=transform_worker) if transform_worker else None,
        )
        Path(transform.file_path).write_text(textwrap.dedent(WORKER_TRANSFORM))
        return Pipeline.get(pipeline.uuid, repo_path=self.repo_path), load.uuid, transform.uuid

    def test_the_settings_table_sets_and_clears_where_a_block_runs(self):
        # What the pipeline settings' Save sends for the blocks whose worker changed.
        pipeline, load, transform = self.pipeline(
            environment=dict(worker='feast'), load_worker='mlflow',
        )

        def update(block, worker):
            configuration = dict(pipeline.get_block(block).configuration or {})
            asyncio.run(pipeline.update(dict(blocks=[dict(
                configuration={**configuration, 'python_worker': worker}, uuid=block,
            )]), update_content=True))
            saved = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
            # Only that block is sent: the other one stays, in its place.
            self.assertEqual(list(saved.blocks_by_uuid), [load, transform])
            return environments.worker_selection(saved.get_block(block))

        self.assertEqual(update(transform, 'mage'), 'mage')
        # Cleared with null: the configuration is not empty, so it is saved, and the block
        # runs in the pipeline's default.
        self.assertEqual(update(load, None), 'feast')
        self.assertEqual(update(transform, None), 'feast')

    def test_a_worker_has_the_name_and_description_people_give_it(self):
        folder = self.worker('feast', lock=False)
        before = environments.named_workers(self.repo_path)['feast']
        self.assertEqual((before.label, before.display_name), (None, 'feast'))
        pyproject = folder / 'pyproject.toml'
        pyproject.write_text(pyproject.read_text() + textwrap.dedent('''
            [tool.mageml.worker]
            label = "Feast worker"
            description = "Feature retrieval with Feast; pandas 2"
            combine = false
        '''))
        worker = environments.named_workers(self.repo_path)['feast']
        self.assertEqual(
            (worker.label, worker.description, worker.combine, worker.display_name),
            ('Feast worker', 'Feature retrieval with Feast; pandas 2', False, 'Feast worker'),
        )
        # Naming it is not a change of packages: the prepared environment stays valid.
        self.assertEqual(worker.digest, before.digest)
        [described] = environments.describe_workers(self.repo_path)
        self.assertEqual((described['name'], described['label']), ('feast', 'Feast worker'))

    def test_several_blocks_get_a_worker_at_once_and_nothing_changes_on_a_bad_one(self):
        self.worker('feast', lock=False)
        pipeline, load, transform = self.pipeline()
        changed = environments.assign_worker(pipeline, [load, transform], 'Feast')
        self.assertEqual(changed, [load, transform])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual(
            [pipeline.get_block(u).configuration.get('python_worker') for u in (load, transform)],
            ['feast', 'feast'],
        )
        # Already there: nothing to change.
        self.assertEqual(environments.assign_worker(pipeline, [load], 'feast'), [])
        with self.assertRaisesRegex(environments.PipelineEnvironmentError, 'no Python worker'):
            environments.assign_worker(pipeline, [load], 'spark')
        with self.assertRaisesRegex(environments.PipelineEnvironmentError, 'has no block'):
            environments.assign_worker(pipeline, [load, 'missing'], None)
        self.assertEqual(
            pipeline.get_block(load).configuration.get('python_worker'), 'feast',
            'a bad block in the list changes none of them',
        )
        self.assertEqual(environments.assign_worker(pipeline, [load], None), [load])
        self.assertEqual(environments.assign_worker(pipeline, [transform], 'mage'), [transform])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertNotIn('python_worker', pipeline.get_block(load).configuration or {})
        self.assertEqual(pipeline.get_block(transform).configuration['python_worker'], 'mage')

    def test_workers_combine_with_the_same_versions_with_changes_or_not_at_all(self):
        environments.manage._combine_cache.clear()
        self.worker('old-six', dependencies=['six==1.16.0'])
        # Not named packaging: a project cannot depend on itself.
        self.worker('pack-tools', dependencies=['packaging==24.1', 'six==1.16.0'])
        self.worker('any-six', dependencies=['six>=1.16'])
        self.worker('new-six', dependencies=['six==1.17.0'])

        same = environments.combine_check(self.repo_path, ['old-six', 'pack-tools'])
        self.assertEqual(same['state'], 'same')
        # six, which both install, once.
        self.assertGreater(same['saved_bytes'], 0)
        self.assertEqual(same['saved_bytes'], same['sizes']['old-six'])
        self.assertEqual(same['combined_size'] + same['saved_bytes'], sum(same['sizes'].values()))

        changes = environments.combine_check(self.repo_path, ['old-six', 'any-six'])
        self.assertEqual(changes['state'], 'changes')
        self.assertEqual(changes['changes']['any-six'],
                         [dict(package='six', **{'from': '1.17.0', 'to': '1.16.0'})])
        self.assertEqual(changes['changes']['old-six'], [])

        conflict = environments.combine_check(self.repo_path, ['old-six', 'new-six'])
        self.assertEqual(conflict['state'], 'conflict')
        self.assertIn('six==1.16.0', conflict['reason'])
        self.assertIn('unsatisfiable', conflict['reason'])

        # Answers are kept by the locks: the same question again runs no resolution.
        with patch('subprocess.run', side_effect=AssertionError):
            self.assertEqual(
                environments.combine_check(self.repo_path, ['pack-tools', 'old-six'])['state'],
                'same',
            )

    def test_a_check_says_same_when_no_version_moves_and_unchecked_without_a_lock(self):
        environments.manage._combine_cache.clear()
        self.worker('old-six', dependencies=['six==1.16.0'])
        self.worker('pack-tools', dependencies=['packaging==24.1', 'six==1.16.0'])
        real = subprocess.run

        def pinned_fails(command, **kwargs):
            # CI (cda7afdcc): the resolution at the locked versions failed and the free one
            # moved nothing; the page said "can run as one worker if 0 packages change".
            if 'compile' in command and '-c' in command:
                return subprocess.CompletedProcess(command, 2, '', 'error: no reason')
            return real(command, **kwargs)

        with patch('subprocess.run', side_effect=pinned_fails):
            result = environments.combine_check(self.repo_path, ['old-six', 'pack-tools'])
        self.assertEqual(result['state'], 'same')
        self.assertEqual(result['changes'], {'old-six': [], 'pack-tools': []})
        self.assertGreater(result['saved_bytes'], 0)

        environments.manage._combine_cache.clear()

        def export_fails(command, **kwargs):
            if 'export' in command:
                return subprocess.CompletedProcess(
                    command, 2, '', 'warning: x\nerror: The lockfile is not valid\n')
            return real(command, **kwargs)

        with patch('subprocess.run', side_effect=export_fails):
            result = environments.combine_check(self.repo_path, ['old-six', 'pack-tools'])
        self.assertEqual(result['state'], 'unchecked')
        self.assertEqual(result['reason'], 'uv could not read the uv.lock of old-six: '
                                           'error: The lockfile is not valid')
        # Not kept: the next check runs uv again.
        self.assertFalse(environments.manage._combine_cache)

    def test_the_api_answers_whether_workers_combine_for_editors(self):
        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType
        from mage_ai.tests.factory import create_user

        environments.manage._combine_cache.clear()
        self.worker('old-six', dependencies=['six==1.16.0'])
        self.worker('new-six', dependencies=['six==1.17.0'])

        def ask(user, workers):
            return asyncio.run(BaseOperation(
                action=OperationType.CREATE, payload=dict(python_worker_combination=dict(
                    workers=workers)),
                resource='python_worker_combinations', user=user,
            ).execute())

        from mage_ai.orchestration.db.models.oauth import Role

        Role.create_default_roles()
        editor = create_user(roles_new=[Role.get_role('Editor')])
        result = ask(editor, ['old-six', 'new-six'])
        self.assertIn('python_worker_combination', result, result)
        answer = result['python_worker_combination']
        self.assertEqual((answer['id'], answer['state']), ('old-six+new-six', 'conflict'))
        self.assertEqual(ask(editor, ['old-six'])['error']['code'], 400)
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        self.assertEqual(ask(viewer, ['old-six', 'new-six'])['error']['code'], 403)

    def test_combining_writes_one_worker_and_moves_the_blocks_to_it(self):
        self.worker('feast', dependencies=['six==1.16.0'], lock=False)
        self.worker('mlflow', dependencies=['packaging==24.1'], lock=False)
        pipeline, load, transform = self.pipeline(
            environment=dict(worker='feast'), transform_worker='mlflow',
        )
        folder, moved = environments.combine_into(pipeline, ['feast', 'mlflow'], 'features')
        self.addCleanup(shutil.rmtree, folder, True)
        self.assertEqual(sorted(moved), sorted([load, transform]))
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual(pipeline.environment['worker'], 'features')
        self.assertEqual(pipeline.get_block(transform).configuration['python_worker'],
                         'features')
        # load inherits the pipeline's worker, so it has none of its own.
        self.assertNotIn('python_worker', pipeline.get_block(load).configuration or {})
        worker = environments.named_workers(self.repo_path)['features']
        self.assertEqual(worker.label, 'feast + mlflow')
        text = (folder / 'pyproject.toml').read_text()
        self.assertIn('dependencies = ["six==1.16.0", "packaging==24.1", "pyarrow"]', text)
        # The old workers stay until someone deletes them.
        self.assertIn('feast', environments.named_workers(self.repo_path))

    def test_a_worker_kept_apart_is_not_combined(self):
        environments.manage._combine_cache.clear()
        folder = self.worker('gpu', dependencies=['six==1.16.0'])
        self.worker('tools', dependencies=['six==1.16.0'])
        pyproject = folder / 'pyproject.toml'
        pyproject.write_text(pyproject.read_text() + '\n[tool.mageml.worker]\ncombine = false\n')
        result = environments.combine_check(self.repo_path, ['gpu', 'tools'])
        self.assertEqual((result['state'], result['reason']),
                         ('kept_apart', 'gpu says combine = false.'))

    def test_the_digest_of_a_worker_without_mageml_settings_is_unchanged(self):
        # Workers prepared before labels existed keep their environments.
        text = b'[project]\nname = "x"\n\n[tool.uv]\nindex-url = "https://example.com"\n'
        self.assertEqual(environments.environment_bytes(text), text)
        named = text + b'\n[tool.mageml.worker]\nlabel = "X"\n'
        self.assertEqual(environments.environment_bytes(named), text)

    def test_a_block_runs_in_its_prepared_worker_and_passes_a_frame_to_mages_python(self):
        self.worker()
        pipeline, load, transform = self.pipeline(load_worker='Legacy')
        [worker] = environments.named_workers(self.repo_path).values()
        self.assertEqual((worker.alias, worker.prepared), ('legacy', False))
        with self.assertRaisesRegex(Exception, 'not prepared.*mage workers prepare legacy'):
            pipeline.get_block(load).execute_sync()

        environments.prepare(worker, log=lambda line: None)
        pipeline.get_block(load).execute_sync()
        pipeline.get_block(transform).execute_sync()

        frame = pipeline.variable_manager.get_variable(pipeline.uuid, transform, 'output_0')
        self.assertEqual(frame['six'].tolist(), ['1.16.0'])
        self.assertTrue(frame['python'][0].startswith(self.cache))
        # The transformer selects no worker: MageML's own Python and six.
        self.assertEqual(frame['next_six'].tolist(), ['1.17.0'])
        self.assertEqual(frame['next_python'].tolist(), [sys.executable])

    def test_the_pipeline_selects_a_worker_and_a_block_can_choose_mages_python(self):
        environments.prepare(
            environments.named_workers(str(self.worker().parent.parent))['legacy'],
            log=lambda line: None,
        )
        pipeline, load, transform = self.pipeline(
            environment=dict(worker='legacy'), transform_worker='mage',
        )
        pipeline.get_block(load).execute_sync()
        pipeline.get_block(transform).execute_sync()
        frame = pipeline.variable_manager.get_variable(pipeline.uuid, transform, 'output_0')
        self.assertEqual((frame['six'][0], frame['next_six'][0]), ('1.16.0', '1.17.0'))

    def test_a_run_looks_for_its_workers_before_its_first_block(self):
        self.worker('later')
        pipeline, load, transform = self.pipeline(transform_worker='later')
        unprepared, problems = environments.check_workers(pipeline)
        self.assertEqual(([w.alias for w in unprepared], problems), (['later'], []))

        # A condition may leave the block out of the run; another machine has its own.
        block = pipeline.get_block(transform)
        with patch.object(pipeline.get_block(load), 'conditional_blocks', ['weekday']):
            self.assertEqual(environments.check_workers(pipeline), ([], []))
        with patch.object(block, 'executor_type', 'k8s'):
            self.assertEqual(environments.check_workers(pipeline), ([], []))
        with patch.object(pipeline, 'executor_type', 'k8s'):
            self.assertEqual(environments.check_workers(pipeline), ([], []))

        block.configuration = dict(python_worker='nowhere')
        unprepared, [problem] = environments.check_workers(pipeline)
        self.assertEqual(unprepared, [])
        self.assertIn('"nowhere", which does not exist', problem)

    def test_a_triggered_run_without_its_worker_runs_no_block(self):
        from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
        from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        self.worker('later')
        pipeline, _, _ = self.pipeline(transform_worker='later')
        run = trigger_pipeline(pipeline.uuid)
        PipelineScheduler(run).start(should_schedule=False)
        run.refresh()
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.FAILED)
        self.assertIn('mage workers prepare later', run.metrics['workers_error'])
        self.assertEqual(
            {b.status for b in BlockRun.query.filter(BlockRun.pipeline_run_id == run.id)}
            - {BlockRun.BlockRunStatus.INITIAL}, set())

    def test_mage_run_offers_to_prepare_a_worker_in_a_terminal(self):
        import typer

        from mage_ai.cli import main

        self.worker('later')
        pipeline, _, _ = self.pipeline(transform_worker='later')
        for terminal, answer, expected in ((False, None, None), (True, False, None),
                                           (True, True, ['later'])):
            with self.subTest(terminal=terminal, answer=answer), \
                    patch('sys.stdin') as stdin, \
                    patch.object(typer, 'confirm', return_value=answer) as confirm, \
                    patch.object(environments, 'prepare') as prepare:
                stdin.isatty.return_value = terminal
                if expected:
                    main._workers_ready(pipeline)
                    self.assertEqual([c.args[0].alias for c in prepare.call_args_list], expected)
                else:
                    with self.assertRaises(typer.Exit):
                        main._workers_ready(pipeline)
                    prepare.assert_not_called()
                self.assertEqual(confirm.called, terminal)

    def test_an_unknown_worker_names_the_projects_workers(self):
        self.worker()
        pipeline, load, _ = self.pipeline(load_worker='faest')
        with self.assertRaisesRegex(
            Exception, 'selects Python worker "faest", which does not exist.*legacy',
        ):
            pipeline.get_block(load).execute_sync()

    def test_a_broken_worker_is_named_with_why_in_a_run_and_an_export(self):
        from mage_ai.pipeline_services import export

        folder = self.worker(name='mangled')
        (folder / 'pyproject.toml').write_text('<<<<<<< HEAD\n[project]\n')
        pipeline, load, _ = self.pipeline(load_worker='mangled')
        with self.assertRaisesRegex(
            Exception, 'selects Python worker "mangled", which cannot be used: '
                       'python_workers/mangled/pyproject.toml cannot be read',
        ):
            pipeline.get_block(load).execute_sync()
        with self.assertRaisesRegex(export.ExportError, 'which cannot be used'):
            export.capture(self.repo_path, [pipeline.uuid])

    def test_a_lock_that_does_not_match_its_project_says_to_lock_again(self):
        folder = self.worker(name='stale')
        pyproject = folder / 'pyproject.toml'
        pyproject.write_text(pyproject.read_text().replace('"six==1.16.0"', '"six==1.15.0"'))
        worker = environments.named_workers(self.repo_path)['stale']
        with self.assertRaisesRegex(
            environments.PipelineEnvironmentError,
            'uv.lock does not match pyproject.toml. Run "uv lock" in python_workers/stale',
        ):
            environments.prepare(worker, log=lambda line: None)
        self.assertFalse(worker.prepared)

    def test_a_worker_without_a_lock_is_refused(self):
        self.worker(name='unlocked', lock=False)
        worker = environments.named_workers(self.repo_path)['unlocked']
        with self.assertRaisesRegex(environments.PipelineEnvironmentError, 'has no uv.lock'):
            environments.prepare(worker, log=lambda line: None)

    def test_an_export_takes_the_worker_its_blocks_share(self):
        from mage_ai.pipeline_services import export

        self.worker()
        shared, _, _ = self.pipeline(environment=dict(worker='legacy'))
        captured = export.capture(self.repo_path, [shared.uuid])
        self.assertEqual(captured.requirements['six'], '1.16.0')
        self.assertNotIn('python_workers', captured.manifest)

    def test_an_export_of_blocks_in_several_workers_builds_each_into_the_image(self):
        from mage_ai.pipeline_services import export

        self.worker()
        mixed, load, transform = self.pipeline(load_worker='legacy')
        captured = export.capture(self.repo_path, [mixed.uuid])
        # The transformer selects no worker: the image's Python has MageML's packages.
        self.assertEqual(captured.requirements['six'], importlib.metadata.version('six'))
        self.assertEqual(captured.manifest['python_workers'],
                         {'legacy': 'workers/legacy/.venv/bin/python'})
        blocks = {b['uuid']: b for b in captured.manifest['pipelines'][0]['blocks']}
        self.assertEqual(blocks[load].get('python_worker'), 'legacy')
        self.assertNotIn('python_worker', blocks[transform])

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        with patch.object(export.context, '_write_python_lock'):
            export.write(captured, str(out), force=True)
        self.assertTrue((out / 'workers' / 'legacy' / 'uv.lock').is_file())
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('COPY workers/legacy/ /srv/mage-service/workers/legacy/', dockerfile)
        self.assertIn('uv sync --locked --no-dev', dockerfile)

    def test_an_export_builds_workers_with_the_same_versions_as_one_environment(self):
        from mage_ai.pipeline_services import export

        environments.manage._combine_cache.clear()
        self.worker('alpha', dependencies=['six==1.16.0'])
        self.worker('beta', dependencies=['six==1.16.0', 'packaging==24.1'])
        self.worker('gamma', dependencies=['six==1.17.0'])
        pipeline, load, transform = self.pipeline(load_worker='alpha', transform_worker='beta')
        last = Block.create(f'{pipeline.uuid}_last', 'transformer', self.repo_path,
                            pipeline=pipeline, upstream_block_uuids=[transform],
                            configuration=dict(python_worker='gamma'))
        Path(last.file_path).write_text(textwrap.dedent(WORKER_TRANSFORM))
        tail = Block.create(f'{pipeline.uuid}_tail', 'transformer', self.repo_path,
                            pipeline=pipeline, upstream_block_uuids=[last.uuid])
        Path(tail.file_path).write_text(textwrap.dedent(WORKER_TRANSFORM))
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

        captured = export.capture(self.repo_path, [pipeline.uuid])
        # alpha and beta resolve to the same versions; gamma's six differs.
        self.assertEqual(captured.manifest['python_workers'], {
            'alpha.beta': 'workers/alpha.beta/.venv/bin/python',
            'gamma': 'workers/gamma/.venv/bin/python',
        })
        blocks = {b['uuid']: b for b in captured.manifest['pipelines'][0]['blocks']}
        self.assertEqual([blocks[u].get('python_worker') for u in (load, transform, last.uuid)],
                         ['alpha.beta', 'alpha.beta', 'gamma'])
        self.assertIn('Python workers alpha, beta resolve to the same package versions',
                      '\n'.join(captured.notes))

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        with patch.object(export.context, '_write_python_lock'):
            export.write(captured, str(out), force=True)
        pins = (out / 'workers' / 'alpha.beta' / 'requirements.txt').read_text()
        self.assertIn('six==1.16.0', pins)
        self.assertIn('packaging==24.1', pins)
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('COPY workers/alpha.beta/ /srv/mage-service/workers/alpha.beta/', dockerfile)
        self.assertIn('uv pip sync --python .venv/bin/python', dockerfile)
        self.assertIn('COPY workers/gamma/', dockerfile)

        with patch.dict('os.environ', {'MAGE_EXPORT_MERGE_WORKERS': '0'}):
            apart = export.capture(self.repo_path, [pipeline.uuid])
        self.assertEqual(sorted(apart.manifest['python_workers']), ['alpha', 'beta', 'gamma'])

    def test_an_extra_worker_needs_a_lock_and_gets_its_own_python_in_the_image(self):
        from mage_ai.pipeline_services import export

        folder = self.worker(name='other', lock=False)
        (folder / '.python-version').write_text('3.13\n')
        mixed, load, _ = self.pipeline(load_worker='other')
        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [mixed.uuid])
        self.assertIn('Python worker other has no uv.lock', '\n'.join(caught.exception.problems))

        # Locked, it exports: the image installs Python 3.13 with uv for it, and the
        # worker keeps its .python-version.
        import subprocess

        subprocess.run(['uv', 'lock', '--project', str(folder)], check=True,
                       capture_output=True)
        captured = export.capture(self.repo_path, [mixed.uuid])
        self.assertIn('Python worker other runs on Python 3.13', '\n'.join(captured.notes))
        dockerfile = export.image._worker_installs(captured, '0.11.29')
        self.assertIn('uv python install 3.13', dockerfile)
        self.assertIn('uv venv .venv --python 3.13', dockerfile)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        directory = Path(export.write(captured, out))
        self.assertEqual((directory / 'workers' / 'other' / '.python-version').read_text(),
                         '3.13\n')


@unittest.skipIf(shutil.which('uv') is None, 'uv is not installed')
class WarmWorkerTest(DBTestCase):
    """
    Blocks in a Python worker run in warm processes (data_preparation/warm_workers.py): one
    per block cost about 200 ms (Python's start, pandas and pyarrow), a warm one 5 ms.
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cache = tempfile.mkdtemp()
        cls.patcher = patch.dict('os.environ', {environments.ENVIRONMENTS_DIR_ENV: cls.cache})
        cls.patcher.start()

    @classmethod
    def tearDownClass(cls):
        from mage_ai.data_preparation import warm_workers

        warm_workers.stop_all()
        cls.patcher.stop()
        shutil.rmtree(cls.cache, ignore_errors=True)
        super().tearDownClass()

    def setUp(self):
        super().setUp()
        from mage_ai.data_preparation import warm_workers

        warm_workers.stop_all()
        folder = Path(self.repo_path, environments.WORKERS_DIR, 'plain')
        folder.mkdir(parents=True, exist_ok=True)
        self.addCleanup(shutil.rmtree, folder, True)
        (folder / 'pyproject.toml').write_text(
            '[project]\nname = "mageml-worker-plain"\nversion = "0"\n'
            'requires-python = ">=3.12"\ndependencies = []\n')
        subprocess.run(['uv', 'lock', '--project', str(folder)], check=True,
                       capture_output=True)
        self.worker = environments.named_workers(self.repo_path)['plain']
        environments.prepare(self.worker, log=lambda _: None)

    def run_code(self, body: str):
        import io
        from contextlib import redirect_stdout
        from types import SimpleNamespace

        block = SimpleNamespace(uuid='warm', type='data_loader', configuration={},
                                file_path='', repo_path=self.repo_path)
        code = 'import os, sys, time\n\n@data_loader\ndef load(*args, **kwargs):\n' + \
            textwrap.indent(textwrap.dedent(body), '    ')
        printed = io.StringIO()
        with redirect_stdout(printed):
            outputs, _ = environments.run_block(block, self.worker, code, [], {})
        return outputs[0], printed.getvalue()

    def test_blocks_reuse_a_warm_process_and_print_to_their_own_output(self):
        # Preparing imports its packages once: their first load is paid there, not here.
        (self.worker.directory / environments.MARKER).unlink()
        lines = []
        environments.prepare(self.worker, log=lines.append)
        self.assertTrue(any('Imported its packages once' in line for line in lines), lines)
        first, printed_first = self.run_code("print('first block')\nreturn os.getpid()")
        second, printed_second = self.run_code("print('second block')\nreturn os.getpid()")
        self.assertEqual(first, second)
        self.assertIn('first block', printed_first)
        self.assertNotIn('second block', printed_first)
        self.assertIn('second block', printed_second)
        self.assertNotIn('mage-end', printed_first + printed_second)

        with patch.dict('os.environ', {'MAGE_WARM_WORKERS': '0'}):
            alone, _ = self.run_code('return os.getpid()')
        self.assertNotEqual(alone, first)

    def test_a_block_does_not_move_the_next_ones_directory(self):
        self.run_code("os.chdir('/')\nreturn 1")
        where, _ = self.run_code('return os.getcwd()')
        self.assertEqual(os.path.realpath(where), os.path.realpath(self.repo_path))

    def test_a_block_sees_the_projects_files_as_they_are_now(self):
        # A warm process kept the helper module it imported first: an edit to the project's
        # utils did not reach the next run, as it does in a new process.
        helpers = Path(self.repo_path, 'utils', 'warm_helpers.py')
        helpers.parent.mkdir(exist_ok=True)
        self.addCleanup(helpers.unlink, True)
        code = ('from utils.warm_helpers import VALUE\n'
                "return dict(value=VALUE, pid=os.getpid())")
        helpers.write_text('import os\nVALUE = 1\n\ndef pid():\n    return os.getpid()\n')
        first, _ = self.run_code(code)
        helpers.write_text('import os\nVALUE = 22\n\ndef pid():\n    return os.getpid()\n')
        second, _ = self.run_code(code)
        self.assertEqual((first['value'], second['value']), (1, 22))
        self.assertEqual(first['pid'], second['pid'], 'the same warm process')

    def test_what_a_block_does_to_the_environment_does_not_reach_the_next(self):
        self.run_code("os.environ['LEAKED'] = 'yes'\nsys.path.insert(0, '/nowhere')\nreturn 1")
        seen, _ = self.run_code(
            "return dict(leaked=os.environ.get('LEAKED'), path='/nowhere' in sys.path)")
        self.assertEqual(seen, dict(leaked=None, path=False))

    def test_at_most_a_few_processes_wait_idle_per_environment(self):
        import threading

        from mage_ai.data_preparation import warm_workers

        threads = [threading.Thread(target=self.run_code, args=('time.sleep(0.5)\nreturn 1',))
                   for _ in range(warm_workers.MAX_IDLE_PER_ENVIRONMENT + 2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(warm_workers.idle_count(), warm_workers.MAX_IDLE_PER_ENVIRONMENT)

    def test_a_process_that_dies_fails_its_block_and_the_next_gets_a_new_one(self):
        before, _ = self.run_code('return os.getpid()')
        with self.assertRaisesRegex(environments.PipelineEnvironmentError,
                                    'Python worker "plain" exited with code 7'):
            self.run_code('os._exit(7)')
        after, _ = self.run_code('return os.getpid()')
        self.assertNotEqual(before, after)

    def test_blocks_at_once_get_processes_of_their_own(self):
        import threading

        pids = []

        def run():
            pids.append(self.run_code('time.sleep(0.5)\nreturn os.getpid()')[0])

        threads = [threading.Thread(target=run) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(set(pids)), 2)

    def test_a_block_over_its_workers_memory_limit_is_stopped_and_says_so(self):
        import dataclasses

        self.worker = dataclasses.replace(self.worker, memory_limit=256 * 2 ** 20)
        with self.assertRaisesRegex(
            environments.PipelineEnvironmentError,
            r'Python worker "plain" used [0-9.]+ MiB of memory, over its limit of 256 MiB, '
            r'and was stopped. Raise memory under \[tool.mageml.worker\]',
        ):
            self.run_code("held = bytearray(600 * 2 ** 20)\ntime.sleep(5)\nreturn 1")
        # The next block runs, in a new process.
        self.assertEqual(self.run_code('return 2')[0], 2)
        with patch.dict('os.environ', {'MAGE_WARM_WORKERS': '0'}), \
                self.assertRaisesRegex(environments.PipelineEnvironmentError,
                                       'over its limit of 256 MiB'):
            self.run_code("held = bytearray(600 * 2 ** 20)\ntime.sleep(5)\nreturn 1")

    def test_mageml_s_own_credentials_do_not_reach_a_worker(self):
        with patch.dict('os.environ', {'JWT_SECRET': 'signing', 'MAGE_DATABASE_CONNECTION_URL':
                                       'postgresql://u:p@db/mage', 'MAGE_SECRET_API': 'kept'}):
            from mage_ai.data_preparation import warm_workers

            warm_workers.stop_all()
            seen, _ = self.run_code(
                "return {k: os.environ.get(k) for k in ('JWT_SECRET', "
                "'MAGE_DATABASE_CONNECTION_URL', 'MAGE_SECRET_API')}")
        self.assertEqual(seen, dict(JWT_SECRET=None, MAGE_DATABASE_CONNECTION_URL=None,
                                    MAGE_SECRET_API='kept'))

    def test_a_worn_process_is_replaced_and_a_forked_child_starts_its_own(self):
        from mage_ai.data_preparation import warm_workers

        with patch.object(warm_workers, 'MAX_REQUESTS', 2):
            pids = [self.run_code('return os.getpid()')[0] for _ in range(3)]
        self.assertEqual(pids[0], pids[1])
        self.assertNotEqual(pids[1], pids[2])

        self.assertEqual(warm_workers.idle_count(), 1)
        # As a process forked from this one sees the pool: not its own processes.
        with patch.object(warm_workers, '_owner', -1):
            child, _ = self.run_code('return os.getpid()')
        self.assertNotIn(child, pids)


class WorkersCommandTest(unittest.TestCase):
    """mage workers list and prepare."""

    def test_the_list_says_which_workers_are_prepared(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        runner = CliRunner()
        result = runner.invoke(app, ['workers', 'list', '--project', str(project)])
        self.assertIn('No Python workers', result.output)
        folder = project / environments.WORKERS_DIR / 'Feast_Store'
        folder.mkdir(parents=True)
        (folder / 'pyproject.toml').write_text('[project]\nname = "Feast_Store"\n')
        with patch.dict('os.environ', {environments.ENVIRONMENTS_DIR_ENV: str(project / 'envs')}):
            result = runner.invoke(app, ['workers', 'list', '--project', str(project)])
            self.assertIn('feast-store', result.output)
            self.assertIn('not prepared', result.output)
            result = runner.invoke(app, ['workers', 'prepare', 'other', '--project', str(project)])
        self.assertEqual(result.exit_code, 1)
        self.assertIn('There is no Python worker other; workers: feast-store.', result.output)

    def test_two_workers_with_one_name_are_refused(self):
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        for folder in ('Feast_Store', 'feast-store'):
            path = project / environments.WORKERS_DIR / folder
            path.mkdir(parents=True)
            (path / 'pyproject.toml').write_text('[project]\nname = "same"\n')
        # Neither runs a block: which one a block meant is not known.
        self.assertEqual(environments.named_workers(str(project)), {})
        broken = environments.broken_workers(str(project))
        self.assertRegex(broken['feast-store']['reason'],
                         'python_workers/Feast_Store and python_workers/feast-store are both '
                         'named feast-store')

    def test_a_worker_that_cannot_be_read_leaves_the_others_working(self):
        # One pyproject.toml that is not TOML made every worker, and every block in one,
        # fail with its error.
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        for name, text in (('good', '[project]\nname = "w"\n'), ('bad', '[project\nname ='),
                           ('memory', '[tool.mageml.worker]\nmemory = "plenty"\n')):
            folder = project / environments.WORKERS_DIR / name
            folder.mkdir(parents=True)
            (folder / 'pyproject.toml').write_text(text)

        self.assertEqual(list(environments.named_workers(str(project))), ['good'])
        broken = environments.broken_workers(str(project))
        self.assertEqual(sorted(broken), ['bad', 'memory'])
        self.assertIn('python_workers/bad/pyproject.toml cannot be read', broken['bad']['reason'])
        self.assertIn('memory: "plenty" is not a size', broken['memory']['reason'])

        from types import SimpleNamespace

        block = SimpleNamespace(uuid='score', repo_path=str(project),
                                configuration=dict(python_worker='bad'), pipeline=None)
        with self.assertRaisesRegex(environments.PipelineEnvironmentError,
                                    'Block score selects Python worker "bad", which cannot be '
                                    'used: python_workers/bad/pyproject.toml cannot be read'):
            environments.block_worker(block)

    def test_a_uv_check_that_times_out_is_unchecked_not_an_error(self):
        import subprocess

        workers = {}
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        for name in ('one', 'two'):
            folder = project / environments.WORKERS_DIR / name
            folder.mkdir(parents=True)
            (folder / 'pyproject.toml').write_text(
                f'[project]\nname = "mageml-worker-{name}"\ndependencies = ["six"]\n')
            (folder / 'uv.lock').write_text('version = 1\n')
            workers[name] = folder

        def slow(command, **kwargs):
            raise subprocess.TimeoutExpired(command, kwargs.get('timeout'))

        with patch('subprocess.run', side_effect=slow):
            answer = environments.combine_check(str(project), ['one', 'two'])
        self.assertEqual(answer['state'], 'unchecked')

    def test_sizes_are_read_in_people_s_units(self):
        cases = {'4 GiB': 4 * 2 ** 30, '512MB': 512 * 10 ** 6, '2g': 2 * 10 ** 9,
                 '1.5 GiB': int(1.5 * 2 ** 30), 2 ** 30: 2 ** 30, '': None, None: None}
        for value, size in cases.items():
            self.assertEqual(environments.parse_bytes(value), size, value)
        for value, message in (('lots', 'is not a size'), ('10 MB', 'less than 64 MiB')):
            with self.assertRaisesRegex(ValueError, message):
                environments.parse_bytes(value)
        self.assertEqual(environments.format_bytes(int(1.5 * 2 ** 30)), '1.5 GiB')

    def test_a_worker_runs_on_the_python_its_requires_python_allows(self):
        minor = sys.version_info.minor
        own, newer, older = f'3.{minor}', f'3.{minor + 1}', f'3.{minor - 1}'
        # uv sync gave requires-python >= 3.13 the newest Python while the worker said 3.12.
        # The cases follow the Python the tests run on.
        cases = {
            None: own, f'>={own}': own, f'>={newer}': newer, f'=={older}.*': older,
            f'<{own}': older, f'~={newer}.1': newer, 'not a specifier': own,
        }
        for requires, python in cases.items():
            self.assertEqual(environments.workers._worker_python(requires), python, requires)

        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        folder = project / environments.WORKERS_DIR / 'newer'
        folder.mkdir(parents=True)
        (folder / 'pyproject.toml').write_text(f'[project]\nrequires-python = ">={newer}"\n')
        worker = environments.named_workers(str(project))['newer']
        self.assertEqual(worker.python, newer)
        (folder / '.python-version').write_text('3.14\n')
        worker = environments.named_workers(str(project))['newer']
        self.assertEqual(worker.python, '3.14')

        environment = project / 'environment'
        environment.mkdir()
        (environment / 'pyvenv.cfg').write_text('home = /x\nversion_info = 3.14.6\n')
        environments.builds._check_python(worker, environment)
        (environment / 'pyvenv.cfg').write_text('home = /x\nversion_info = 3.12.11\n')
        with self.assertRaisesRegex(
            environments.PipelineEnvironmentError,
            'asks for Python 3.14, and its requires-python made uv use Python 3.12.11',
        ):
            environments.builds._check_python(worker, environment)

    @unittest.skipUnless(shutil.which('uv'), 'needs uv')
    def test_a_worker_keeps_its_python_when_the_server_has_uv_python(self):
        """
        Images with uv often set UV_PYTHON. uv then refused to lock a worker that asks for
        another Python, or prepared it on that one, and the message blamed .python-version.
        """
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        folder = project / environments.WORKERS_DIR / 'plain'
        folder.mkdir(parents=True)
        own = f'{sys.version_info.major}.{sys.version_info.minor}'
        (folder / 'pyproject.toml').write_text(
            '[project]\nname = "mageml-worker-plain"\nversion = "0"\n'
            f'requires-python = "=={own}.*"\n')
        with patch.dict('os.environ', {
            environments.ENVIRONMENTS_DIR_ENV: str(project / 'envs'),
            # A Python that is not there: uv stops as soon as it reads the variable.
            'UV_PYTHON': str(project / 'another-python'),
        }):
            environments._run(
                [environments._uv(), 'lock', '--project', str(folder)], lambda _: None)
            worker = environments.named_workers(str(project))['plain']
            environments.prepare(worker, log=lambda _: None)
            config = (worker.directory / 'pyvenv.cfg').read_text()
        self.assertRegex(config, rf'version_info = {re.escape(own)}\b')

    def test_a_prepare_removes_the_older_environments_of_its_worker_only(self):
        cache = Path(tempfile.mkdtemp())
        project = Path(tempfile.mkdtemp())
        for path in (cache, project):
            self.addCleanup(shutil.rmtree, path, True)
        folder = project / environments.WORKERS_DIR / 'feast'
        folder.mkdir(parents=True)
        (folder / 'pyproject.toml').write_text('[project]\nname = "mageml-worker-feast"\n')
        other = str(project / environments.WORKERS_DIR / 'other')

        def environment(name, source, prepared_at):
            directory = cache / name
            directory.mkdir()
            (directory / environments.MARKER).write_text(json.dumps(dict(
                source=source, prepared_at=prepared_at)))
            return directory

        with patch.dict('os.environ', {environments.ENVIRONMENTS_DIR_ENV: str(cache)}):
            worker = environments.named_workers(str(project))['feast']
            source = str(folder.resolve())
            oldest = environment('oldest', source, 1)
            older = environment('older', source, 2)
            previous = environment('previous', source, 3)
            current = environment(worker.directory.name, source, 4)
            not_ours = environment('not_ours', other, 0)
            before_markers = cache / 'unmarked'
            (before_markers / environments.MARKER).parent.mkdir()
            (before_markers / environments.MARKER).write_text('{}')
            lines = []
            environments.builds._remove_superseded(worker, lines.append)
        self.assertEqual(sorted(p.name for p in cache.iterdir()),
                         sorted([current.name, previous.name, not_ours.name, 'unmarked']))
        self.assertFalse(oldest.exists() or older.exists())
        self.assertEqual(len(lines), 2)

    def test_a_worker_is_named_by_its_folder_and_found_by_its_old_project_name(self):
        from types import SimpleNamespace

        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        # A worker made before workers were named by their folder.
        path = project / environments.WORKERS_DIR / 'features'
        path.mkdir(parents=True)
        (path / 'pyproject.toml').write_text('[project]\nname = "feast-store"\n')
        self.assertEqual(list(environments.named_workers(str(project))), ['features'])

        def block(selected):
            return SimpleNamespace(configuration=dict(python_worker=selected),
                                   repo_path=str(project), pipeline=None)

        self.assertEqual(environments.worker_selection(block('Feast_Store')), 'features')
        self.assertEqual(environments.worker_selection(block('features')), 'features')
        self.assertEqual(environments.worker_selection(block('other')), 'other')

    def test_workers_from_the_empty_template_are_shown_by_their_names(self):
        # The Empty template labeled each one "Python worker": two in a list looked the same.
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        for name in ('tools', 'reports'):
            folder = environments.new_worker(str(project), name, 'empty')
            self.assertNotIn('label =', (folder / 'pyproject.toml').read_text())
        environments.new_worker(str(project), 'scoring', 'empty', label='Scoring')

        workers = environments.named_workers(str(project))
        self.assertEqual(sorted(w.display_name for w in workers.values()),
                         ['Scoring', 'reports', 'tools'])

    def test_a_worker_named_like_the_package_it_needs_is_written_and_checked(self):
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        # uv takes a project "feast" for the feast it depends on: the lock fails on the
        # version, or the package is never installed.
        folder = environments.new_worker(str(project), 'feast', 'feast')
        self.assertIn('name = "mageml-worker-feast"', (folder / 'pyproject.toml').read_text())
        worker = environments.named_workers(str(project))['feast']
        environments.builds._check_project_name(worker)

        own = project / environments.WORKERS_DIR / 'pandas'
        own.mkdir(parents=True)
        (own / 'pyproject.toml').write_text(
            '[project]\nname = "Pandas"\ndependencies = ["pandas>=2", "pyarrow"]\n')
        with self.assertRaisesRegex(
            environments.PipelineEnvironmentError,
            'its project is named "Pandas", like the package it needs.*'
            'name = "mageml-worker-pandas"',
        ):
            environments.prepare(environments.named_workers(str(project))['pandas'],
                                 log=lambda _: None)


class RunRecordWorkersTest(DBTestCase):
    """A run's record names the worker each block selects and how it was prepared."""

    def test_the_record_holds_each_blocks_worker(self):
        from mage_ai.orchestration import run_records

        folder = Path(self.repo_path, environments.WORKERS_DIR, 'feast')
        folder.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, folder, True)
        (folder / 'pyproject.toml').write_text('[project]\nname = "feast"\n')
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        Block.create(f'{pipeline.uuid}_features', 'data_loader', self.repo_path,
                     pipeline=pipeline, configuration=dict(python_worker='feast'))
        Block.create(f'{pipeline.uuid}_plain', 'data_loader', self.repo_path, pipeline=pipeline)
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

        record = run_records.environment(pipeline)['python_workers']

        self.assertEqual(list(record), [f'{pipeline.uuid}_features'])
        entry = record[f'{pipeline.uuid}_features']
        self.assertEqual(
            (entry['worker'], entry['definition'], entry['prepared']),
            ('feast', 'python_workers/feast', False),
        )


class PythonWorkerApiTest(DBTestCase):
    """GET /api/python_workers and POST to prepare one, as the Settings page uses them."""

    def setUp(self):
        super().setUp()
        from mage_ai.tests.factory import create_user

        self.owner = create_user(_owner=True)
        folder = Path(self.repo_path, environments.WORKERS_DIR, 'feast')
        folder.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, folder, True)
        (folder / 'pyproject.toml').write_text(
            '[project]\nname = "feast"\ndependencies = ["feast[redis]>=0.50"]\n'
        )

    def call(self, action, pk=None, payload=None):
        from mage_ai.api.operations.base import BaseOperation

        return asyncio.run(BaseOperation(
            action=action, pk=pk, payload=payload or {}, resource='python_workers',
            user=self.owner,
        ).execute())

    def test_workers_are_listed_and_a_prepare_reports_its_lines_and_outcome(self):
        from mage_ai.api.operations.constants import OperationType

        [worker] = self.call(OperationType.LIST)['python_workers']
        self.assertEqual(
            (worker['name'], worker['dependencies'], worker['locked'], worker['prepared']),
            ('feast', ['feast[redis]>=0.50'], False, False),
        )

        def fake_prepare(worker, log=print):
            log('Resolved 3 packages')
            raise environments.PipelineEnvironmentError('the lock is missing')

        with patch.object(environments.prepares, 'prepare', side_effect=fake_prepare):
            started = self.call(OperationType.CREATE,
                                payload=dict(python_worker=dict(name='Feast')))
            job = started['python_worker']['job']
            for _ in range(100):
                if job['state'] != 'running':
                    break
                time.sleep(0.05)
                job = self.call(OperationType.DETAIL, pk='feast')['python_worker']['job']

        self.assertEqual(job['state'], 'failed')
        self.assertEqual(job['lines'], ['Resolved 3 packages'])
        self.assertEqual(job['problems'], ['the lock is missing'])

        missing = self.call(OperationType.DETAIL, pk='other')
        self.assertEqual(missing['error']['code'], 404)
        self.assertIn('workers: feast', missing['error']['message'])


class NewWorkerTest(DBTestCase):
    """A Python worker added from a template: written, then locked and prepared in the
    background; its name checked first."""

    def setUp(self):
        super().setUp()
        from mage_ai.tests.factory import create_user

        self.owner = create_user(_owner=True)
        self.addCleanup(shutil.rmtree, Path(self.repo_path, environments.WORKERS_DIR), True)

    def call(self, payload):
        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType

        return asyncio.run(BaseOperation(
            action=OperationType.CREATE, payload=dict(python_worker=payload),
            resource='python_workers', user=self.owner,
        ).execute())

    def test_a_worker_from_a_template_is_written_locked_and_prepared(self):
        import subprocess

        steps = []

        def fake_lock(command, **kwargs):
            # Locked in a scratch folder before the worker exists (python_workers.create).
            steps.append(command[1])
            folder = Path(command[-1])
            self.assertFalse(str(folder).startswith(self.repo_path))
            (folder / 'uv.lock').write_text('version = 1\n')
            return subprocess.CompletedProcess(command, 0, '', '')

        def fake_prepare(worker, log=print):
            steps.append(f'prepare {worker.alias} {worker.label}')

        with patch('subprocess.run', side_effect=fake_lock), \
                patch.object(environments.prepares, 'prepare', side_effect=fake_prepare):
            started = self.call(dict(name='Feast', template='feast', label='Online features'))
            for _ in range(100):
                job = environments.prepare_job(self.repo_path, 'feast')
                if job['state'] != 'running':
                    break
                time.sleep(0.05)

        self.assertEqual(started['python_worker']['name'], 'feast')
        self.assertEqual(job['state'], 'completed', job['problems'])
        self.assertEqual(steps, ['lock', 'prepare feast Online features'])
        pyproject = Path(self.repo_path, environments.WORKERS_DIR, 'feast', 'pyproject.toml')
        text = pyproject.read_text()
        self.assertIn('"pandas>=2.2,<3"', text)
        self.assertIn('label = "Online features"', text)
        self.assertIn('description = "Feature retrieval with Feast, which needs pandas 2"', text)

    def test_the_api_combines_workers_for_a_pipeline_and_prepares_the_new_one(self):
        from mage_ai.data_preparation.models.block import Block

        for name, dependency in (('feast', 'six==1.16.0'), ('mlflow', 'packaging==24.1')):
            folder = Path(self.repo_path, environments.WORKERS_DIR, name)
            folder.mkdir(parents=True)
            (folder / 'pyproject.toml').write_text(
                f'[project]\nname = "{name}"\nversion = "0"\ndependencies = ["{dependency}"]\n')
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        uuids = []
        for worker in ('feast', 'mlflow'):
            block = Block.create(f'{pipeline.uuid}_{worker}', 'data_loader', self.repo_path,
                                 pipeline=pipeline, configuration=dict(python_worker=worker))
            uuids.append(block.uuid)

        steps = []
        with patch.object(environments.prepares, '_run',
                          side_effect=lambda command, log: steps.append(command[1])), \
                patch.object(environments.prepares, 'prepare',
                             side_effect=lambda worker, log=print: steps.append('prepare')):
            self.call(dict(name='both', combine=['feast', 'mlflow'],
                           pipeline_uuid=pipeline.uuid))
            for _ in range(100):
                job = environments.prepare_job(self.repo_path, 'both')
                if job and job['state'] != 'running':
                    break
                time.sleep(0.05)
        self.assertEqual(steps, ['lock', 'prepare'])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual(
            [pipeline.get_block(u).configuration['python_worker'] for u in uuids],
            ['both', 'both'],
        )
        self.assertEqual(environments.named_workers(self.repo_path)['both'].label,
                         'feast + mlflow')
        refused = self.call(dict(name='other', combine=['feast'], pipeline_uuid=pipeline.uuid))
        self.assertEqual(refused['error']['code'], 400)

    def test_names_and_templates_are_checked_before_anything_is_written(self):
        for payload, message in (
            (dict(name='my worker!', template='empty'), 'letters, digits and "-"'),
            (dict(name='tools', template='spark'), 'no worker template spark'),
            (dict(name='mage', template='empty'), 'exists already'),
        ):
            with self.subTest(payload=payload):
                result = self.call(payload)
                self.assertEqual(result['error']['code'], 400)
                self.assertIn(message, result['error']['message'])
        self.assertFalse(Path(self.repo_path, environments.WORKERS_DIR, 'tools').exists())
