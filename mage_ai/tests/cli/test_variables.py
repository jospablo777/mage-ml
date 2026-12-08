"""
`mage variables` (mage_ai/cli/variable_commands.py, CLI4): a pipeline's global variables
listed, set as JSON or text, and unset; and set_global_variable and delete_global_variable
on a project other than the default one (I-1032).
"""
import json
import os
import shutil
import tempfile

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.cli.variable_commands import parse_value
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.variable_manager import (
    delete_global_variable,
    set_global_variable,
)
from mage_ai.tests.base_test import DBTestCase


class VariablesCliTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.runner = CliRunner()
        self.uuid = f'cli_vars_{abs(hash(self._testMethodName)) % 10 ** 8}'
        Pipeline.create(self.uuid, repo_path=self.repo_path)
        self.addCleanup(lambda: Pipeline.get(self.uuid, repo_path=self.repo_path).delete())

    def cli(self, *args):
        return self.runner.invoke(app, ['variables', *args], catch_exceptions=False)

    def stored(self):
        return Pipeline.get(self.uuid, repo_path=self.repo_path).variables or {}

    def test_set_list_change_and_unset(self):
        empty = self.cli('list', self.repo_path, self.uuid)
        self.assertEqual(empty.exit_code, 0, empty.output)
        self.assertIn('has no global variables', empty.output)

        for name, value, shown in [
            ('region', 'south', 'region = south (str)'),
            ('limit', '42', 'limit = 42 (int)'),
            ('dry_run', 'true', 'dry_run = true (bool)'),
            ('code', '"042"', 'code = 042 (str)'),
            ('stores', '["Heredia", "Limón"]', '(list)'),
        ]:
            answer = self.cli('set', self.repo_path, self.uuid, name, value)
            self.assertEqual(answer.exit_code, 0, answer.output)
            self.assertIn(f'Set {self.uuid}.', answer.output)
            self.assertIn(shown, answer.output)
        self.assertEqual(self.stored(), {
            'region': 'south', 'limit': 42, 'dry_run': True, 'code': '042',
            'stores': ['Heredia', 'Limón'],
        })

        listed = self.cli('list', self.repo_path, self.uuid)
        self.assertEqual(listed.exit_code, 0, listed.output)
        self.assertEqual(listed.output.splitlines()[0].split(), ['NAME', 'TYPE', 'VALUE'])
        self.assertIn('Limón', listed.output)
        as_json = json.loads(self.cli('list', self.repo_path, self.uuid, '--json').output)
        self.assertEqual(as_json['limit'], 42)

        changed = self.cli('set', self.repo_path, self.uuid, 'limit', '7')
        self.assertIn(f'Changed {self.uuid}.limit = 7 (int)', changed.output)

        unset = self.cli('unset', self.repo_path, self.uuid, 'limit')
        self.assertEqual(unset.exit_code, 0, unset.output)
        self.assertNotIn('limit', self.stored())

    def test_mistakes_are_named(self):
        missing = self.cli('list', self.repo_path, self.uuid + 'x')
        self.assertEqual(missing.exit_code, 4)
        self.assertIn(f'No pipeline {self.uuid}x. Did you mean: {self.uuid}?', missing.output)

        bad_name = self.cli('set', self.repo_path, self.uuid, 'two words', '1')
        self.assertEqual(bad_name.exit_code, 2)
        self.assertIn('not a name blocks can read', bad_name.output)

        self.cli('set', self.repo_path, self.uuid, 'region', 'south')
        typo = self.cli('unset', self.repo_path, self.uuid, 'regoin')
        self.assertEqual(typo.exit_code, 4)
        self.assertIn('Did you mean: region?', typo.output)

    def test_values_read_as_json_or_text(self):
        self.assertEqual(parse_value('3.5'), 3.5)
        self.assertEqual(parse_value('null'), None)
        self.assertEqual(parse_value('{"a": 1}'), {'a': 1})
        self.assertEqual(parse_value('north'), 'north')
        self.assertEqual(parse_value('"7"'), '7')


class GlobalVariablesOfAnotherProjectTest(DBTestCase):
    def test_set_and_delete_work_on_the_given_project(self):
        """
        Both loaded the pipeline from the default project first: a pipeline of another
        project failed there (I-1032).
        """
        other = tempfile.mkdtemp(prefix='other_project_')
        self.addCleanup(shutil.rmtree, other, True)
        os.makedirs(os.path.join(other, 'pipelines'))
        Pipeline.create('elsewhere', repo_path=other)
        self.assertFalse(os.path.exists(os.path.join(self.repo_path, 'pipelines', 'elsewhere')))

        set_global_variable('elsewhere', 'region', 'south', repo_path=other)
        self.assertEqual(Pipeline.get('elsewhere', repo_path=other).variables,
                         {'region': 'south'})
        delete_global_variable('elsewhere', 'region', repo_path=other)
        self.assertEqual(Pipeline.get('elsewhere', repo_path=other).variables, {})
