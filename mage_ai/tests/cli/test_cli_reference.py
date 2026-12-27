"""
The CLI reference (mage_ai/cli/reference.py, CLI1): every command is on a docs page and has
a purpose, the docs' CLI pages are what scripts/docs/cli_reference.py writes, `mage help`
shows a command's reference, and the examples marked runs: true run, in order, in a fresh
project, as recorded.
"""
import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mage_ai.cli import reference

ROOT = Path(__file__).resolve().parents[3]


def generator():
    spec = importlib.util.spec_from_file_location(
        'cli_reference', ROOT / 'scripts' / 'docs' / 'cli_reference.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CliReferenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.found = reference.commands()

    def test_every_command_is_on_a_page_with_a_purpose(self):
        missing = [path for path in self.found if reference.page_of(path) is None]
        self.assertEqual(missing, [], 'add them to reference.PAGES')
        undocumented = [path for path, command in self.found.items() if not command.purpose]
        self.assertEqual(undocumented, [], 'give them a docstring')

    def test_the_pages_are_what_the_generator_writes(self):
        expected = generator().pages()
        on_disk = {p.name: p.read_text(encoding='utf-8')
                   for p in (ROOT / 'docs' / 'cli').glob('*.mdx')}
        self.assertEqual(sorted(on_disk), sorted(expected))
        stale = [name for name, text in expected.items() if on_disk.get(name) != text]
        self.assertEqual(stale, [], 'run: uv run python scripts/docs/cli_reference.py')

    def test_examples_name_commands_that_exist(self):
        unknown = [path for path in reference.examples() if path not in self.found]
        self.assertEqual(unknown, [])

    def test_purposes_in_listings_are_cut_at_a_word(self):
        self.assertEqual(reference.short('one two three', 10), 'one two…')
        self.assertEqual(reference.short('one, two', 7), 'one…')
        self.assertEqual(reference.short('abcdefghij', 5), 'abcd…')
        self.assertEqual(reference.short('short'), 'short')
        for line in reference.listing().splitlines():
            if line.startswith('  '):
                self.assertLessEqual(len(line.split(None, 1)[-1]), 90 + 28, line)

    def test_mage_help_shows_a_commands_reference(self):
        text = reference.text('workers list', self.found)
        self.assertIn('Usage: mage workers list [OPTIONS]', text)
        self.assertIn('--project', text)

    @unittest.skipUnless(os.getenv('MAGE_TEST_CLI_EXAMPLES') or os.getenv('CI'),
                         'runs pipelines; set MAGE_TEST_CLI_EXAMPLES=1')
    def test_the_runnable_examples_run(self):
        work = tempfile.mkdtemp(prefix='cli_examples_')
        env = dict(os.environ, MAGE_DATA_DIR=os.path.join(work, 'data'),
                   MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                   DISABLE_AUTO_BROWSER_OPEN='1')
        env.pop('ENV', None)
        # Through the mage command users run (the Rust front end, when installed).
        script = os.path.join(os.path.dirname(sys.executable), 'mage')
        mage = [script] if os.path.isfile(script) else [sys.executable, '-m',
                                                         'mage_ai.cli.main']
        for items in reference.examples().values():
            for example in items:
                if not example.get('runs'):
                    continue
                folder = work
                for step in example['run'].split(' && '):
                    program, *arguments = step.split()
                    if program == 'cd':
                        folder = os.path.join(folder, *arguments)
                        continue
                    self.assertEqual(program, 'mage', example['run'])
                    done = subprocess.run(mage + arguments, cwd=folder, env=env,
                                          capture_output=True, text=True, timeout=600)
                    self.assertEqual(
                        done.returncode, 0,
                        f'{step}: {done.stdout[-2000:]}{done.stderr[-2000:]}')


class ArgumentNameTest(unittest.TestCase):
    """typer 0.29's arguments have no human_readable_name: mage help failed (I-1044)."""

    def test_an_argument_without_human_readable_name_is_named(self):
        from types import SimpleNamespace

        from mage_ai.cli import reference

        self.assertEqual(reference.argument_name(
            SimpleNamespace(display_name_raw='project_path', name='project_path')),
            'project_path')
        self.assertEqual(reference.argument_name(SimpleNamespace(name='pipeline_uuid')),
                         'pipeline_uuid')
        self.assertEqual(reference.argument_name(
            SimpleNamespace(human_readable_name='PATH', name='path')), 'PATH')
