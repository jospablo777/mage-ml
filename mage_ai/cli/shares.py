"""`mage shares`: Delta Sharing of datasets (data_preparation/sharing.py): the shares of
shares.yaml, a recipient's token as a profile file, and revoking it."""
import json
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import _e, app
from mage_ai.cli.promotions import _project


@app.command('shares')
def shares_command(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    action: Union[str, None] = typer.Argument(None, help='token or revoke.'),
    share: Union[str, None] = typer.Argument(None, help='the share, as in shares.yaml.'),
    recipient: Union[str, None] = typer.Argument(None, help='a recipient of the share.'),
    days: int = typer.Option(365, help='how long a new token lasts.'),
    endpoint: Union[str, None] = typer.Option(
        None, help='the server address recipients reach, ending in /delta-sharing '
        '(default: MAGE_PUBLIC_HOST/delta-sharing).'),
    output: Union[str, None] = typer.Option(None, help='write the profile file here.'),
):
    """List the shares (shares.yaml) with their tables and recipients; `token` makes a
    recipient's token and prints its profile file (shown once); `revoke` removes a
    recipient's tokens."""
    from mage_ai.data_preparation import sharing

    project_path = _project(project_path)
    try:
        if action is None:
            found = sharing.load(project_path)
            if not found:
                typer.echo('No shares: add shares.yaml (see the Delta Sharing docs).')
            tokens = sharing._tokens(project_path)
            for listed in found:
                typer.echo(f'{listed["name"]}')
                for entry in listed['tables']:
                    try:
                        _dataset, version, _path = sharing.published(project_path, entry)
                        state = f'version {version}'
                    except sharing.SharingError as error:
                        state = str(error)
                    typer.echo(f'  {entry["schema"]}.{entry["name"]}  dataset '
                               f'{entry["dataset"]}  {state}')
                for name in listed['recipients']:
                    held = [t for t in tokens.values()
                            if t.get('share') == listed['name'] and t.get('recipient') == name]
                    expiry = max((t['expires'] for t in held), default=None)
                    typer.echo(f'  recipient {name}: '
                               + (f'{len(held)} token(s), until {expiry}' if held
                                  else 'no token'))
            return
        if action not in ('token', 'revoke') or not share or not recipient:
            print('[red]Use: mage shares <project> token|revoke <share> <recipient>[/red]')
            raise typer.Exit(code=2)
        if action == 'revoke':
            removed = sharing.revoke(project_path, share, recipient)
            typer.echo(f'Revoked {removed} token(s) of {recipient} on {share}.')
            return
        profile = sharing.issue_token(project_path, share, recipient, days=days,
                                      endpoint=endpoint)
    except sharing.SharingError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    text = json.dumps(profile, indent=2)
    if output:
        import os

        descriptor = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
            file.write(text + '\n')
        typer.echo(f'Wrote the profile of {recipient} to {output}: send it to them '
                   'privately; it is not shown again.')
    else:
        typer.echo(text)
