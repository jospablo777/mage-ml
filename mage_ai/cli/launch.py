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
import errno
import os
import sys

RUST_CLI = 'mage-cli.exe' if os.name == 'nt' else 'mage-cli'
# Commands the Rust front end answers itself (rust/mageml_cli/src/main.rs; a test keeps the
# two lists equal). Help of any command is native too. The rest run here, in this process:
# going through the front end would start Python twice (about 20 ms more).
NATIVE = ('help', 'agents', 'triggers', 'runs', 'logs', 'health', 'status', 'doctor', 'config',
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


# Errors that come from what was typed: a file, folder or pipeline that is not there, or a
# name the file system refuses. They printed Python tracebacks; DEBUG=1 still shows them.
_INPUT_ERRNOS = {errno.ENOENT, errno.EACCES, errno.EEXIST, errno.ENOTDIR, errno.EISDIR,
                 errno.ENAMETOOLONG}


def _command_words(app, args) -> str:
    """The command a run of the CLI named, such as `feature-store compare`."""
    import typer

    words, command = [], typer.main.get_command(app)
    for word in args:
        # Not isinstance(command, click.Group): Typer's groups come from its own copy of click.
        commands = getattr(command, 'commands', {})
        if word not in commands:
            break
        words.append(word)
        command = commands[word]
    return ' '.join(words)


def _input_error(error: BaseException) -> str:
    """The error in one line when it comes from the command's input; '' otherwise."""
    from mage_ai.data_preparation.models.errors import PipelineNotFoundError

    if isinstance(error, PipelineNotFoundError):
        return str(error)
    if isinstance(error, OSError) and error.errno in _INPUT_ERRNOS:
        name = str(error.filename if error.filename is not None else '')
        name = name if len(name) <= 120 else f'{name[:117]}...'
        return f'{error.strerror}: {name}' if name else str(error.strerror)
    return ''


def write_lines_as_printed() -> None:
    """
    Into a file or a pipe, Python keeps output until some kilobytes have gathered: the log
    of a run under cron, CI or nohup stayed empty while a block waited for its retry, and the
    run looked frozen (F-16). Each line is written when it ends, as in a terminal.
    """
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(line_buffering=True)
        except (AttributeError, ValueError):
            # Not a text file of the interpreter's own, or closed.
            pass


def python_main() -> None:
    write_lines_as_printed()
    from mage_ai.cli.main import app

    try:
        app(prog_name='mage')
    except Exception as error:
        from mage_ai.shared.environments import is_debug

        message = '' if is_debug() else _input_error(error)
        if not message:
            raise
        from mage_ai.cli import messages

        messages.error(f'{message}\n  (DEBUG=1 mage ... shows the traceback)',
                       _command_words(app, sys.argv[1:]))
        sys.exit(1)


def overlay_python():
    """
    The Python of a `uv run --with <packages>` environment that extends this one, or None.
    The `mage` script starts the Python it was installed with, so in
    `uv run --with "pyspark[connect]" mage spark-stream ...` the packages --with added were
    missing. uv's overlay names the environment it extends in its pyvenv.cfg.
    """
    venv = os.environ.get('VIRTUAL_ENV')
    if not venv or os.path.realpath(venv) == os.path.realpath(sys.prefix):
        return None
    try:
        with open(os.path.join(venv, 'pyvenv.cfg'), encoding='utf-8') as file:
            settings = dict(
                (key.strip(), value.strip())
                for key, _, value in (line.partition('=') for line in file)
            )
    except OSError:
        return None
    extends = settings.get('extends-environment')
    if not extends or os.path.realpath(extends) != os.path.realpath(sys.prefix):
        return None
    python = (os.path.join(venv, 'Scripts', 'python.exe') if os.name == 'nt'
              else os.path.join(venv, 'bin', 'python'))
    return python if os.path.isfile(python) else None


def main() -> None:
    python = overlay_python()
    if python:
        arguments = [python, '-m', 'mage_ai.cli.launch', *sys.argv[1:]]
        if os.name == 'nt':
            import subprocess

            sys.exit(subprocess.call(arguments))
        os.execv(python, arguments)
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


if __name__ == '__main__':
    main()
