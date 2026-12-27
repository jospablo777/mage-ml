"""Every command takes the project as its first argument, with --project, or from the
current folder (F-31)."""
import os
import tempfile
import unittest
from pathlib import Path

import typer
from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.cli.project_argument import NAMES, place_project


def commands(group=None, path=()):
    group = group or typer.main.get_command(app)
    for name, command in group.commands.items():
        if hasattr(command, 'commands'):
            yield from commands(command, (*path, name))
        else:
            yield ' '.join((*path, name)), command


def project_parameter(command):
    return next((p for p in command.params if p.name in NAMES), None)


class ProjectArgumentTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(folder.name)
        for name in ('shop', 'plain'):
            Path(name).mkdir()
        Path('shop/metadata.yaml').write_text('')

    def parsed(self, name, command, words):
        """The project and the other arguments, as the command receives them."""
        context = command.make_context(name, place_project(command, list(words)),
                                       resilient_parsing=True)
        project = project_parameter(command)
        others = [context.params.get(p.name) for p in command.params
                  if p.param_type_name == 'argument' and p is not project]
        words = [w for v in others for w in (v if isinstance(v, (list, tuple)) else [v])]
        return context.params[project.name], [str(w) for w in words if w is not None]

    def test_every_command_with_a_project_takes_it_in_every_way(self):
        checked = 0
        for name, command in commands():
            if project_parameter(command) is None or name == 'init':
                continue
            required = [p for p in command.params if p.param_type_name == 'argument'
                        and p.required and p.name not in NAMES]
            others = ['7'] * len(required)
            for words in (['shop', *others], ['--project', 'shop', *others],
                          [*others, '--project=shop']):
                with self.subTest(name, words=words):
                    project, rest = self.parsed(name, command, words)
                    self.assertEqual(os.path.basename(str(project)), 'shop')
                    # An argument with a default (service rollout's action) follows them.
                    self.assertEqual(rest[:len(others)], others)
            checked += 1
        self.assertGreater(checked, 90)

    def test_inside_a_project_it_can_be_left_out(self):
        os.chdir('shop')
        for name, command in commands():
            parameter = project_parameter(command)
            if parameter is None or not parameter.required:
                continue
            others = ['7'] * sum(p.required for p in command.params
                                 if p.param_type_name == 'argument' and p is not parameter)
            with self.subTest(name):
                self.assertEqual(self.parsed(name, command, others), ('.', others))

    def words(self, name, text):
        return ' '.join(place_project(dict(commands())[name], text.split()))

    def test_outside_a_project_nothing_is_guessed(self):
        self.assertEqual(self.words('run', 'sales'), 'sales')
        self.assertEqual(self.words('clean-old-logs', ''), '')
        os.chdir('shop')
        self.assertEqual(self.words('run', 'sales --var day=1'), '. sales --var day=1')
        self.assertEqual(self.words('clean-old-logs', ''), '.')

    def test_a_name_is_not_taken_for_a_project(self):
        # A folder without metadata.yaml that has the name of the service.
        self.assertEqual(self.words('service build', 'plain'), 'plain')
        self.assertEqual(self.words('rust add', 'plain zip'), 'plain zip')
        self.assertEqual(self.words('rust add', '. zip regex'), '--project . zip regex')
        self.assertEqual(self.words('service build', 'shop'), 'shop')
        self.assertEqual(self.words('service build', 'shop shop'), '--project shop shop')

    def test_options_keep_their_values(self):
        os.chdir('shop')
        self.assertEqual(self.words('runs list', '--limit 5'), '. --limit 5')
        self.assertEqual(self.words('runs show', '--json 12'), '--json . 12')
        self.assertEqual(self.words('run', '--nosuch 1 sales'), '--nosuch 1 sales')
        self.assertEqual(self.words('feature-store skew', '. churn'), 'churn .')


class StorageProjectTest(unittest.TestCase):
    def test_the_current_project_is_counted_and_a_missing_one_is_said(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as folder:
            self.addCleanup(os.chdir, os.getcwd())
            os.chdir(folder)
            with patch('mage_ai.system.storage.usage.scan', return_value=[]) as scan, \
                    patch('mage_ai.cli.storage.max', return_value=1, create=True):
                shown = CliRunner().invoke(app, ['storage', 'show'])
                self.assertIsNone(scan.call_args.args[0])
                self.assertIn("The outputs of a project's blocks are not counted", shown.output)
                Path('metadata.yaml').write_text('')
                for words in (['storage', 'show'], ['storage', 'show', '.']):
                    shown = CliRunner().invoke(app, words)
                    self.assertEqual(scan.call_args.args[0], os.path.realpath(folder))
                    self.assertNotIn('not counted', shown.output)
