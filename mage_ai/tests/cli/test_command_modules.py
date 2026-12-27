"""The `mage` command is split into modules that register their commands on one app."""
import ast
import unittest
from pathlib import Path

import typer

CLI = Path(__file__).resolve().parents[2] / 'cli'
# launch and python_cli start the CLI; they register no commands.
NOT_COMMANDS = {'__init__', 'app', 'main', 'utils', 'reference', 'launch', 'python_cli', 'messages',
                'project_argument'}


class CommandModulesTest(unittest.TestCase):
    def test_main_imports_every_command_module(self):
        tree = ast.parse((CLI / 'main.py').read_text())
        imported = [alias.name.rsplit('.', 1)[-1] for node in tree.body
                    if isinstance(node, ast.Import) for alias in node.names
                    if alias.name.startswith('mage_ai.cli.')]
        modules = {p.stem for p in CLI.glob('*.py')} - NOT_COMMANDS
        self.assertEqual(set(imported), modules)

    def test_the_command_groups_and_their_commands_are_there(self):
        from mage_ai.cli.main import app

        command = typer.main.get_command(app)
        names = command.list_commands(None)
        for name in ('init', 'start', 'run', 'contract-check', 'spark-stream', 'verify-fusion',
                     'r', 'rust', 'examples', 'export', 'service', 'data', 'workers', 'golden',
                     'feature-store'):
            self.assertIn(name, names)
        # Commands in the order they are defined, core commands first.
        self.assertEqual(names[:3], ['init', 'start', 'run'])
        self.assertLess(names.index('export'), names.index('service'))
        self.assertIn('deploy', command.get_command(None, 'service').list_commands(None))

    def test_no_module_shadows_the_standard_library(self):
        # `python mage_ai/cli/main.py` puts this folder first on sys.path: a secrets.py here
        # replaced the standard `secrets` for every import after it, and the server did not
        # start (I-1022).
        import sys

        shadows = sorted(p.name for p in CLI.glob('*.py')
                         if p.stem in sys.stdlib_module_names)
        self.assertEqual(shadows, [])
