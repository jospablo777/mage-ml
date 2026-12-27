"""
`mage config`, `mage status` and `mage doctor` (CLI4). The Rust front end answers them
(rust/mageml_cli/src/system.rs), without starting MageML's Python, which is when they help
most. `mage config` here resolves the settings as MageML does, and is what the tests compare
the Rust resolution with; status and doctor need the Rust CLI.
"""
import json
import os
from typing import Dict, Optional
from urllib.parse import urlparse

import typer

from mage_ai.cli.app import ProjectCommands, app
from mage_ai.cli.messages import error

PROJECT = typer.Argument('.', help='path of the MageML project (the current folder by '
                         'default).')
JSON_OUTPUT = typer.Option(False, '--json', help='print JSON (documented keys).')


def masked(url: str) -> str:
    """A database URL without its password; postgresql+psycopg2:// reads postgresql://."""
    for prefix in ('postgresql+psycopg2://', 'postgresql+psycopg://', 'postgres://'):
        if url.startswith(prefix):
            url = 'postgresql://' + url[len(prefix):]
    if url.startswith('sqlite:///'):
        return 'sqlite:///' + os.path.abspath(url[len('sqlite:///'):])
    parsed = urlparse(url)
    if parsed.password is None:
        return url
    scheme, rest = url.split('://', 1)
    credentials, host = rest.rsplit('@', 1)
    return f'{scheme}://{credentials.split(":", 1)[0]}:***@{host}'


def resolved(project_path: str) -> Dict[str, Optional[str]]:
    """The settings as MageML resolves them for the project."""
    from mage_ai.settings.repo import get_variables_dir, set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)
    from mage_ai.orchestration.db import db_connection_url

    variables = get_variables_dir(repo_path=project_path)
    return dict(project=project_path, variables_dir=variables,
                database=masked(db_connection_url),
                logs_dir=os.getenv('LOGS_DIR_PATH') or variables)


@app.command('config')
def config(project_path: str = PROJECT, as_json: bool = JSON_OUTPUT):
    """
    Show the settings a project runs with and where each comes from: the folder for outputs
    and logs, the metadata database (password hidden), the Python the CLI uses.
    """
    if not os.path.isdir(project_path):
        error(f'No project at {os.path.realpath(project_path)}.', 'config')
        raise typer.Exit(code=4)
    found = resolved(project_path)
    if as_json:
        typer.echo(json.dumps({k: dict(value=v) for k, v in found.items()}, indent=2))
        return
    width = max(len(k) for k in found)
    for key, value in found.items():
        typer.echo(f'{key:<{width}}  {value}')


def _needs_rust(command: str) -> None:
    error(f'mage {command} is part of the Rust CLI (mageml-cli, installed with MageML); it is '
          'not installed in this environment, or MAGE_CLI=python is set.', command)
    raise typer.Exit(code=1)


@app.command('status')
def status(
    project_path: str = PROJECT,
    port: int = typer.Option(6789, '--port', help="the server's port."),
    as_json: bool = JSON_OUTPUT,
):
    """
    Show what runs now: whether the server answers, which host's scheduler holds the project
    (and its last heartbeat), runs running and waiting, the database and the engine.
    """
    _needs_rust('status')


@app.command('doctor')
def doctor(
    project_path: str = PROJECT,
    as_json: bool = JSON_OUTPUT,
    fix: bool = typer.Option(False, '--fix', help='remove the variables_dir lines pipelines keep '
                             'from mage-ai, which MageML ignores.'),
):
    """
    Check what MageML needs (the project, its database, disk space, Python and MageML, the
    CLI's version, uv, Rust, R, Docker, the server's port) and say how to fix each problem.
    Exits with 1 when something must be fixed. --fix corrects what is safe to correct.
    """
    _needs_rust('doctor')


@app.command('completions')
def completions(shell: str = typer.Argument(..., help='bash, zsh or fish.')):
    """
    Print shell completion for mage: commands, subcommands and options. For bash:
    mage completions bash > ~/.local/share/bash-completion/completions/mage; zsh: mage
    completions zsh > "${fpath[1]}/_mage"; fish: mage completions fish >
    ~/.config/fish/completions/mage.fish.
    """
    _needs_rust('completions')


pipelines_app = typer.Typer(
    cls=ProjectCommands, help='List, show, draw and validate pipelines.')
app.add_typer(pipelines_app, name='pipelines')
PIPELINE = typer.Argument(..., help='the pipeline.')


@pipelines_app.command('list')
def pipelines_list(project_path: str = PROJECT, as_json: bool = JSON_OUTPUT):
    """List a project's pipelines: type, blocks, triggers (active of all) and the last run."""
    _needs_rust('pipelines list')


@pipelines_app.command('graph')
def pipelines_graph(
    project_path: str = PROJECT,
    pipeline: str = PIPELINE,
    status: bool = typer.Option(False, '--status', help="color the blocks by the last run's "
                                'statuses.'),
    as_json: bool = JSON_OUTPUT,
):
    """
    Draw a pipeline's blocks in layers, each with the blocks it waits for, colored by type
    or, with --status, by how they ended in the last run.
    """
    _needs_rust('pipelines graph')


@pipelines_app.command('show')
def pipelines_show(
    project_path: str = PROJECT,
    pipeline: str = PIPELINE,
    port: int = typer.Option(6789, '--port', help="the server's port, for the editor's "
                             'address.'),
    as_json: bool = JSON_OUTPUT,
):
    """
    Show a pipeline: its blocks with what each waits for, the settings its runs use (retries,
    concurrency, executor, each block's own) with where each is set, its global variables,
    its triggers, its last runs and the editor's address for it.
    """
    _needs_rust('pipelines show')


@pipelines_app.command('validate')
def pipelines_validate(
    project_path: str = PROJECT,
    pipeline: Optional[str] = typer.Argument(
        None, help='the pipeline; every pipeline of the project when it is left out.'),
):
    """
    Check a pipeline, or every pipeline of the project, a line for each: every upstream block
    exists, no cycle, every block's type and language is one MageML runs, every block's file is
    there, Python files parse, and each Python or R block marks its function for its type
    (@data_loader, ...); each problem with its fix. Exits with 1 when there is one.
    """
    _needs_rust('pipelines validate')


@app.command('tui')
def tui(
    project_path: str = PROJECT,
    light: bool = typer.Option(False, '--light', help='colors for a light terminal.'),
):
    """
    Every pipeline of the project at a glance, in the terminal: its state, last runs, 7-day
    success, p50 duration and triggers. Enter opens a pipeline's health, g its graph, r reads
    again, q quits.
    """
    _needs_rust('tui')


@app.command('upgrade-check')
def upgrade_check(as_json: bool = JSON_OUTPUT):
    """
    Check for a newer MageML release than the one installed (the repository's latest
    release, as the server's header badge does). Exits 0 when up to date, 1 when a newer
    release is out, 3 when the release list cannot be reached: a script can act on it.
    """
    import asyncio

    from mage_ai.server.constants import VERSION
    from mage_ai.server.version_check import (
        UPDATE_CHECK_REPOSITORY,
        fetch_published_version,
        newer_version,
    )

    latest = asyncio.run(fetch_published_version())
    newer = latest is not None and newer_version(VERSION, latest) != VERSION
    notes = (f'https://github.com/{UPDATE_CHECK_REPOSITORY}/releases/tag/v{latest}'
             if newer else None)
    if as_json:
        typer.echo(json.dumps(dict(installed=VERSION, latest=latest, newer=newer,
                                   release_notes=notes), indent=2))
    elif latest is None:
        error(f'The release list of {UPDATE_CHECK_REPOSITORY} could not be read (no network, '
              f'or GitHub limits unsigned requests); mage-ml {VERSION} is installed.',
              'upgrade-check')
    elif newer:
        typer.echo(f'MageML {latest} is out; this is {VERSION}.')
        typer.echo('  Upgrade: uv pip install --upgrade mage-ml')
        typer.echo(f'  What changed: {notes}')
    else:
        typer.echo(f'MageML {VERSION} is the newest release.')
    raise typer.Exit(code=3 if latest is None else (1 if newer else 0))
