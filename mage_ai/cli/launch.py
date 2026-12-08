"""
The `mage` command (CLI_RUST.md). For help and the commands that read state (triggers,
runs, logs, health) it runs the Rust front end, `mage-cli` from the mageml-cli wheel, in
this process's place: they answer without importing MageML (about 25 ms, against 300 ms).
Other commands run here, in the Python CLI; the front end also hands them to it
(mage_ai/cli/python_cli.py) when it is run directly.

Without the binary (a checkout before its build), or with MAGE_CLI=python, the Python CLI
runs here, as before. This module imports nothing of mage_ai until then: it is on the path
of every `mage` command.
"""
import os
import sys

RUST_CLI = 'mage-cli.exe' if os.name == 'nt' else 'mage-cli'
# Commands the Rust front end answers itself (rust/mageml_cli/src/main.rs; a test keeps the
# two lists equal). Help of any command is native too. The rest run here, in this process:
# going through the front end would start Python twice (about 20 ms more).
NATIVE = ('help', 'triggers', 'runs', 'logs', 'health', 'status', 'doctor', 'config',
          'completions', 'pipelines', 'tui')


def wants_rust(args) -> bool:
    if not args:
        return True
    before_separator = args[:args.index('--')] if '--' in args else args
    return args[0] in NATIVE or '--help' in before_separator


def rust_cli():
    """The front end installed with this interpreter's packages, never another one on PATH
    (its commands could be another version's)."""
    if os.environ.get('MAGE_CLI') == 'python':
        return None
    import sysconfig

    for folder in (sysconfig.get_path('scripts'), os.path.dirname(sys.executable)):
        candidate = os.path.join(folder or '', RUST_CLI)
        if folder and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def python_main() -> None:
    from mage_ai.cli.main import app

    app(prog_name='mage')


def main() -> None:
    binary = rust_cli() if wants_rust(sys.argv[1:]) else None
    if binary:
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable)
        try:
            if os.name == 'nt':
                import subprocess

                sys.exit(subprocess.call([binary, *sys.argv[1:]], env=env))
            os.execve(binary, [binary, *sys.argv[1:]], env)
        except OSError as error:
            print(f'mage: the Rust CLI at {binary} did not start ({error}); using the '
                  'Python CLI.', file=sys.stderr)
    python_main()
