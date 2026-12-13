"""`mage apps`: data apps (mage_ai/apps/data_apps.py), listed, or one run in the foreground
while it is written."""
import os
import subprocess
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import _e, app
from mage_ai.cli.promotions import _project


@app.command('apps')
def apps_command(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    name: Union[str, None] = typer.Argument(None, help='an app, to run it.'),
    port: int = typer.Option(8600, help='the port to run the app on, at 127.0.0.1.'),
):
    """List a project's data apps (apps/<name>/app.yaml), or run one at
    http://127.0.0.1:<port>/ until Ctrl+C, with dataset() reading the project's data."""
    from mage_ai.apps import data_apps, gate
    from mage_ai.apps.environment import child_environment

    project_path = _project(project_path)
    if name is None:
        found = data_apps.listed(project_path)
        if not found:
            typer.echo('No apps: add apps/<name>/app.yaml and app.py.')
        for found_app in found:
            if found_app.get('error'):
                print(f'{_e(found_app["name"])}  [red]{_e(found_app["error"])}[/red]')
                continue
            missing = '' if found_app['installed'] else \
                f'  (not installed: {data_apps.FRAMEWORKS[found_app["framework"]]})'
            typer.echo(f'{found_app["name"]}  {found_app["framework"]}  '
                       f'{found_app["role"]} and up{missing}')
        return

    try:
        found_app = data_apps.load(project_path, name)
    except data_apps.AppError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    if not found_app['installed']:
        print(f'[red]{_e(data_apps.missing_message(found_app["framework"]))}[/red]')
        raise typer.Exit(code=1)
    args, extra = data_apps.command(found_app, port, '/')
    env = dict(child_environment(project_path), **extra)
    # Run directly, the app has no proxy to send it a secret (apps/gate.py).
    env.pop(gate.ENV, None)
    typer.echo(f'{found_app["title"]}: http://127.0.0.1:{port}/ (Ctrl+C stops it)')
    try:
        code = subprocess.call(
            args, cwd=os.path.join(project_path, data_apps.APPS_FOLDER, name), env=env,
        )
    except KeyboardInterrupt:
        code = 0
    raise typer.Exit(code=code)
