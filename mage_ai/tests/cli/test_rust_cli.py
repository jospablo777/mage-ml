"""
The Rust front end of the mage command (rust/mageml_cli, CLI_RUST.md): its command reference
is current, its help is the Python CLI's text byte for byte for every command, commands it
does not run itself reach the Python CLI with their arguments and exit code, it starts fast,
and the launcher (mage_ai/cli/launch.py) finds it or falls back to Python.
"""
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from mage_ai.cli import launch, reference

ROOT = Path(__file__).resolve().parents[3]


def binary():
    configured = os.getenv('MAGE_CLI_BINARY')
    if configured:
        return configured
    candidate = Path(sys.executable).parent / launch.RUST_CLI
    return str(candidate) if candidate.is_file() else None


def writer():
    spec = importlib.util.spec_from_file_location(
        'write_commands_json', ROOT / 'scripts' / 'cli' / 'write_commands_json.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CommandsJsonTest(unittest.TestCase):
    def test_the_rust_cli_reference_is_current(self):
        written = (ROOT / 'rust' / 'mageml_cli' / 'commands.json').read_text(encoding='utf-8')
        self.assertEqual(written, writer().text(),
                         'run: uv run python scripts/cli/write_commands_json.py')


class RustCliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = binary()
        if cls.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed (rust/mageml_cli)')
            raise unittest.SkipTest('mage-cli is not built (uv sync builds it)')
        cls.found = reference.commands()

    def cli(self, *args, **kwargs):
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable)
        env.update(kwargs.pop('env', {}))
        return subprocess.run([self.binary, *args], capture_output=True, text=True, env=env,
                              timeout=kwargs.pop('timeout', 120), **kwargs)

    def test_help_is_the_python_reference_for_every_command(self):
        listing = self.cli('help')
        self.assertEqual((listing.returncode, listing.stdout),
                         (0, reference.listing(self.found)))
        for path in self.found:
            with self.subTest(path=path):
                expected = reference.text(path, self.found)
                answer = self.cli('help', *path.split(' '))
                self.assertEqual((answer.returncode, answer.stdout), (0, expected))
                flag = self.cli(*path.split(' '), '--help')
                self.assertEqual(flag.stdout, expected)

    def test_an_unknown_help_topic_suggests_as_python_does(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        for words in (['nosuch'], ['work'], ['workers'], ['run', 'x']):
            with self.subTest(words=words):
                python = CliRunner().invoke(app, ['help', *words])
                rust = self.cli('help', *words)
                self.assertEqual((rust.returncode, rust.stdout),
                                 (python.exit_code, python.stdout))

    def test_a_group_lists_its_commands(self):
        answer = self.cli('workers', '--help')
        self.assertEqual(answer.returncode, 0)
        self.assertIn('workers list', answer.stdout)

    def test_help_of_a_group_is_the_python_listing(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        groups = sorted({' '.join(p.split(' ')[:n]) for p in self.found
                         for n in range(1, len(p.split(' ')))})
        self.assertIn('triggers', groups)
        for group in groups:
            with self.subTest(group=group):
                expected = reference.group_listing(group, self.found)
                python = CliRunner().invoke(app, ['help', *group.split(' ')])
                self.assertEqual((python.exit_code, python.stdout), (0, expected))
                rust = self.cli('help', *group.split(' '))
                self.assertEqual((rust.returncode, rust.stdout), (0, expected))
                self.assertEqual(self.cli(*group.split(' '), '--help').stdout, expected)

    def test_an_unknown_command_of_a_native_group_is_said_without_python(self):
        env = {'MAGE_CLI_PYTHON': '/no/such/python', 'NO_COLOR': '1'}
        cases = [
            (['triggers', 'shw', 'x'], 'No command shw. Did you mean: show?', 'triggers'),
            (['runs', 'lst'], 'No command lst. Did you mean: list?', 'runs'),
            (['pipelines', 'zzzzzz', 'p'],
             'No command zzzzzz. Its commands: graph, list, show, validate.', 'pipelines'),
            # A group the Python CLI runs: answered here too.
            (['secrets', 'lst', 'p'], 'No command lst. Did you mean: list, set?', 'secrets'),
        ]
        for words, message, group in cases:
            with self.subTest(words=words):
                answer = self.cli(*words, env=env)
                self.assertEqual(answer.returncode, 2, answer.stderr)
                self.assertEqual(answer.stdout, '')
                lines = answer.stderr.splitlines()
                self.assertEqual(lines[0], f'✖ mage {group}: {message}')
                self.assertEqual(lines[1].split(), ['→', 'help:', 'mage', 'help', group])
                self.assertIn('docs-md/cli/projects-and-runs.md#mage-' + group, lines[2])
        # A word after a command, not a group, still reaches Python (mage run's project).
        self.assertNotIn('No command', self.cli('run', 'nosuchproject', env=env).stderr)
        # A known command with a mistyped option still reaches Python, which explains it.
        answer = self.cli('triggers', 'list', '--nosuch', env={'NO_COLOR': '1'})
        self.assertEqual(answer.returncode, 2)

    def test_the_documented_error_is_the_cli_s(self):
        """docs/cli/index.mdx shows a mistyped command's error; it linked a section the CLI
        does not (Linux campaign)."""
        text = (ROOT / 'docs' / 'cli' / 'index.mdx').read_text(encoding='utf-8')
        example = re.search(r'```text\n\$ mage (.+?)\n(.*?)```', text, re.S)
        answer = self.cli(*example.group(1).split(), env={'NO_COLOR': '1'})
        self.assertEqual(answer.stderr, example.group(2))

    def test_other_commands_reach_the_python_cli(self):
        answer = self.cli('nosuch-command')
        self.assertEqual(answer.returncode, 2)
        # Typer's message, with the program named mage (colored where CI forces color).
        stderr = re.sub(r'\x1b\[[0-9;]*m', '', answer.stderr)
        self.assertIn("No such command 'nosuch-command'", stderr)
        self.assertIn('Usage: mage', stderr)
        # Arguments arrive unchanged: an option after `--` is not taken as --help.
        answer = self.cli('help', '--', '--help')
        self.assertNotEqual(answer.stdout, reference.listing(self.found))

    def test_the_launcher_sends_the_native_commands_here(self):
        answer = self.cli('__native')
        self.assertEqual(answer.stdout.split(), list(launch.NATIVE))

    @unittest.skipUnless(shutil.which('bash'), 'bash')
    def test_bash_completes_commands_subcommands_and_options(self):
        script = self.cli('completions', 'bash')
        self.assertEqual(script.returncode, 0)
        path = os.path.join(tempfile.mkdtemp(), 'mage.bash')
        with open(path, 'w', encoding='utf-8') as file:
            file.write(script.stdout)
        cases = ((['mage', 'work'], 1, 'workers'), (['mage', 'triggers', 'list', '.', '--pi'], 4,
                 '--pipeline'), (['mage', 'runs', "''"], 2, 'cancel list retry show wait'))
        for words, index, expected in cases:
            with self.subTest(words=words):
                answer = subprocess.run(
                    ['bash', '-c', f'source {path}; COMP_WORDS=({" ".join(words)}); '
                     f'COMP_CWORD={index}; _mage; echo "${{COMPREPLY[@]}}"'],
                    capture_output=True, text=True)
                self.assertEqual(answer.stdout.strip(), expected)
        for shell in ('zsh', 'fish'):
            self.assertEqual(self.cli('completions', shell).returncode, 0)
        wrong = self.cli('completions', 'tcsh')
        self.assertEqual(wrong.returncode, 2)
        self.assertIn('mage help completions', wrong.stderr)

    def test_a_missing_interpreter_is_said(self):
        answer = self.cli('nosuch-command', env=dict(MAGE_CLI_PYTHON='/nonexistent/python'))
        self.assertEqual(answer.returncode, 127)
        self.assertIn('MAGE_CLI_PYTHON', answer.stderr)

    def test_help_answers_without_python(self):
        self.cli('help')
        started = time.perf_counter()
        for _ in range(5):
            self.cli('help', 'run')
        per_call = (time.perf_counter() - started) / 5
        # The Python CLI takes 1 to 2 s; measured about 5 ms on a laptop.
        self.assertLess(per_call, 0.25)


class LauncherTest(unittest.TestCase):
    def test_which_commands_go_to_rust(self):
        for args, expected in (([], True), (['help'], True), (['triggers', 'list', '.'], True),
                               (['run', '.', 'p'], False), (['run', '--help'], True),
                               (['run', '--', '--help'], False), (['workers', 'list'], False)):
            with self.subTest(args=args):
                self.assertEqual(launch.wants_rust(args), expected)

    def test_python_when_asked(self):
        previous = os.environ.get('MAGE_CLI')
        os.environ['MAGE_CLI'] = 'python'
        try:
            self.assertIsNone(launch.rust_cli())
        finally:
            if previous is None:
                os.environ.pop('MAGE_CLI')
            else:
                os.environ['MAGE_CLI'] = previous

    def test_a_uv_overlay_of_this_environment_runs_the_command(self):
        # `uv run --with "pyspark[connect]" mage ...` ran the project's own Python (the
        # script's shebang), without the packages --with added.
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as overlay:
            python = Path(overlay, 'Scripts' if os.name == 'nt' else 'bin',
                          'python.exe' if os.name == 'nt' else 'python')
            python.parent.mkdir()
            python.write_text('')
            config = Path(overlay, 'pyvenv.cfg')
            config.write_text(f'home = /usr\nextends-environment = {sys.prefix}\n')
            with patch.dict(os.environ, {'VIRTUAL_ENV': overlay}):
                self.assertEqual(launch.overlay_python(), str(python))
                config.write_text('home = /usr\nextends-environment = /elsewhere\n')
                self.assertIsNone(launch.overlay_python(), 'another environment')
                config.write_text('home = /usr\n')
                self.assertIsNone(launch.overlay_python(), 'a plain virtual environment')
            with patch.dict(os.environ, {'VIRTUAL_ENV': sys.prefix}):
                self.assertIsNone(launch.overlay_python(), 'this environment itself')

    def test_the_mage_command_runs_the_front_end_when_installed(self):
        script = Path(sys.executable).parent / 'mage'
        if binary() is None or not script.is_file():
            self.skipTest('mage-cli or the mage script is not installed')
        answer = subprocess.run([str(script), 'help', 'run'], capture_output=True, text=True,
                                timeout=120)
        self.assertEqual(answer.stdout, reference.text('run'))
        python = subprocess.run([str(script), 'help', 'run'], capture_output=True, text=True,
                                timeout=120, env=dict(os.environ, MAGE_CLI='python'))
        self.assertEqual(python.stdout, answer.stdout)
