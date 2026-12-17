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
    import logging

    from mage_ai.data_preparation import sharing

    project_path = _project(project_path)
    # Versions come from the datasets' block runs: the command read them with no database
    # session ('NoneType' object has no attribute 'query'). Its tables, as triggers do.
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager

    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    try:
        if action is None:
            found = sharing.overview(project_path)
            if not found:
                typer.echo('No shares: add shares.yaml (see the Delta Sharing docs).')
            for listed in found:
                typer.echo(f'{listed["name"]}')
                for table in listed['tables']:
                    state = (f'version {table["version"]}' if table['problem'] is None
                             else table['problem'])
                    typer.echo(f'  {table["schema"]}.{table["name"]}  dataset '
                               f'{table["dataset"]}  {state}')
                for recipient_entry in listed['recipients']:
                    typer.echo(f'  recipient {recipient_entry["name"]}: '
                               + (f'{recipient_entry["tokens"]} token(s), until '
                                  f'{recipient_entry["expires"]}'
                                  if recipient_entry['tokens'] else 'no token'))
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
