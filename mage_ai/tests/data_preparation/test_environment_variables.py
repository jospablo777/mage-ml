"""The `env` map of metadata.yaml reaches the blocks and the programs they start (F-20)."""
import contextlib
import io
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

from mage_ai.data_preparation import environment_variables, warm_workers
from mage_ai.data_preparation.models.block import Block, rust
from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.pipeline_services.export import base
from mage_ai.pipeline_services.export import variables as service_variables
from mage_ai.tests.base_test import DBTestCase

NAMES = ('F20_LEVEL', 'F20_ROWS', 'F20_FAST', 'F20_FROM')


def pipeline(env=None, folder=None, uuid='sales'):
    return SimpleNamespace(uuid=uuid, env=env, repo_path=folder)


class ApplyTest(unittest.TestCase):
    def setUp(self):
        for name in NAMES:
            self.assertNotIn(name, os.environ)

    def test_values_are_text_and_null_is_left_out(self):
        self.assertEqual(
            environment_variables.parse(dict(A='x', B=8, C=True, D=1.5, E=None), 'x'),
            dict(A='x', B='8', C='true', D='1.5'))
        self.assertEqual(environment_variables.parse(None, 'x'), {})

    def test_what_is_not_a_variable_is_said_once(self):
        for config, problem in (
            (['A=1'], 'must be a map'),
            ({'1A': 'x'}, 'is not a name'),
            ({'A-B': 'x'}, 'is not a name'),
            ({'A': ['x']}, 'must be a text'),
        ):
            with self.assertRaisesRegex(environment_variables.EnvironmentVariablesError,
                                        problem) as raised:
                environment_variables.parse(config, 'pipeline sales')
            self.assertIn('pipeline sales', str(raised.exception))
            # A block does not wait and try again for it.
            self.assertFalse(raised.exception.retryable)

    def test_child_programs_get_them_and_they_go_away(self):
        with environment_variables.applied(pipeline(dict(F20_LEVEL='debug'))):
            seen = subprocess.run(
                [sys.executable, '-c', 'import os; print(os.environ["F20_LEVEL"])'],
                capture_output=True, text=True, check=True).stdout
            self.assertEqual(seen.strip(), 'debug')
            self.assertEqual(rust._process_env()['F20_LEVEL'], 'debug')
        self.assertNotIn('F20_LEVEL', os.environ)
        self.assertEqual(environment_variables.active(), ())

    def test_they_go_away_after_an_error(self):
        with self.assertRaises(ZeroDivisionError), \
                environment_variables.applied(pipeline(dict(F20_LEVEL='debug'))):
            raise ZeroDivisionError
        self.assertNotIn('F20_LEVEL', os.environ)

    def test_the_process_s_own_variable_wins(self):
        with patch.dict(os.environ, F20_LEVEL='from the shell'):
            with environment_variables.applied(pipeline(dict(F20_LEVEL='debug'))):
                self.assertEqual(os.environ['F20_LEVEL'], 'from the shell')
            self.assertEqual(os.environ['F20_LEVEL'], 'from the shell')

    def test_blocks_at_once_share_them(self):
        # The first to end does not take the variable from the one that still runs.
        inside, leave, seen = threading.Event(), threading.Event(), []

        def block():
            with environment_variables.applied(pipeline(dict(F20_LEVEL='debug'))):
                inside.set()
                leave.wait(10)
                seen.append(os.environ.get('F20_LEVEL'))

        thread = threading.Thread(target=block)
        thread.start()
        inside.wait(10)
        with environment_variables.applied(pipeline(dict(F20_LEVEL='debug'))):
            pass
        leave.set()
        thread.join()
        self.assertEqual(seen, ['debug'])
        self.assertNotIn('F20_LEVEL', os.environ)

    def test_a_template_is_filled_when_it_runs(self):
        with patch.dict(os.environ, F20_FROM='secret'), environment_variables.applied(
                pipeline(dict(F20_LEVEL="{{ env_var('F20_FROM') }}"))):
            self.assertEqual(os.environ['F20_LEVEL'], 'secret')

    def test_the_pipeline_s_value_replaces_the_project_s(self):
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, 'metadata.yaml').write_text('env: {F20_LEVEL: info, F20_ROWS: 8}\n')
            found = environment_variables.variables(pipeline(dict(F20_LEVEL='debug'), folder))
        self.assertEqual(found, dict(F20_LEVEL='debug', F20_ROWS='8'))

    def test_a_warm_worker_is_not_shared_with_other_variables(self):
        keys = []

        def take(key):
            keys.append(key)
            raise LookupError

        for env in (None, dict(F20_LEVEL='a'), dict(F20_LEVEL='b')):
            with environment_variables.applied(pipeline(env)), \
                    patch.object(warm_workers, '_idle') as idle, \
                    self.assertRaises(LookupError):
                idle.get.side_effect = take
                warm_workers.call('python', 'project', 'worker.py', {})
        self.assertEqual(len(set(keys)), 3)


class BlockTest(DBTestCase):
    def test_a_block_and_its_test_see_them_and_saving_keeps_them(self):
        made = Pipeline.create('env map', repo_path=self.repo_path)
        self.addCleanup(made.delete)
        block = Block.create('show level', BlockType.DATA_LOADER, self.repo_path,
                             language='python', pipeline=made)
        self.addCleanup(lambda: Path(block.file_path).unlink(missing_ok=True))
        Path(block.file_path).write_text(
            'import os\n\n\n@data_loader\ndef load(**kwargs):\n'
            "    print('block', os.environ.get('F20_LEVEL'))\n\n\n"
            '@test\ndef check(*args):\n'
            "    print('test', os.environ.get('F20_LEVEL'))\n")
        path = Path(made.config_path)
        config = yaml.safe_load(path.read_text())
        config['env'] = dict(F20_LEVEL="{{ env_var('F20_FROM') }}")
        path.write_text(yaml.safe_dump(config))

        made = Pipeline.get(made.uuid, repo_path=self.repo_path)
        out = io.StringIO()
        with patch.dict(os.environ, F20_FROM='debug'), contextlib.redirect_stdout(out):
            loaded = made.get_block(block.uuid)
            loaded.execute_sync()
            loaded.run_tests(update_tests=False)
        self.assertIn('block debug', out.getvalue())
        self.assertIn('test debug', out.getvalue())
        self.assertNotIn('F20_LEVEL', os.environ)

        # Saved as it was written, never with the secret.
        made.save()
        self.assertEqual(yaml.safe_load(path.read_text())['env'],
                         dict(F20_LEVEL="{{ env_var('F20_FROM') }}"))


class ServiceTest(unittest.TestCase):
    def capture(self, project, *pipelines, local=False):
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, 'metadata.yaml').write_text(project)
            captured = base.Capture(name='shop', project=Path(folder), manifest={}, local=local)
            problems = []
            for found in pipelines:
                found.repo_path = folder
                service_variables.capture_variables(found, captured, problems)
        return captured, problems

    def test_the_image_sets_them(self):
        captured, problems = self.capture(
            'env: {F20_LEVEL: info, F20_FROM: "a \\"b\\" $C \\\\"}\n', pipeline(dict(F20_ROWS=8)))
        self.assertEqual(problems, [])
        self.assertEqual(
            service_variables.dockerfile_variables(captured),
            "# The env map of the project's metadata.yaml files.\n"
            'ENV F20_FROM="a \\"b\\" \\$C \\\\" \\\n    F20_LEVEL="info" \\\n    F20_ROWS="8"\n')
        self.assertEqual(service_variables.dockerfile_variables(self.capture('', pipeline())[0]),
                         '')

    def test_a_secret_never_goes_into_the_image(self):
        with patch.dict(os.environ, F20_FROM='hunter2'):
            captured, problems = self.capture(
                "variables_dir: {{ env_var('F20_FROM') }}\n"
                "env:\n  F20_LEVEL: {{ env_var('F20_FROM') }}\n",
                pipeline(dict(F20_ROWS="{{ mage_secret_var('rows') }}")))
        self.assertEqual((problems, captured.variables), ([], {}))
        self.assertEqual(len(captured.notes), 2)
        self.assertNotIn('hunter2', ''.join(captured.notes))
        _, problems = self.capture('', pipeline(dict(API_TOKEN='abc')))
        self.assertIn('API_TOKEN looks like a secret', problems[0])
        self.assertNotIn('abc', problems[0])

    def test_pipelines_that_disagree_are_refused(self):
        _, problems = self.capture('env: {F20_ROWS: 1}\n', pipeline(dict(F20_LEVEL='a')),
                                   pipeline(dict(F20_LEVEL='b'), uuid='stock'))
        self.assertEqual(len(problems), 1)
        self.assertIn('pipeline stock sets F20_LEVEL', problems[0])

    def test_a_run_on_this_machine_gets_the_values(self):
        with patch.dict(os.environ, F20_FROM='secret'):
            captured, problems = self.capture(
                '', pipeline(dict(F20_LEVEL="{{ env_var('F20_FROM') }}")), local=True)
        self.assertEqual((problems, captured.local_env), ([], dict(F20_LEVEL='secret')))
