"""
`mage secrets`: the secrets of a project, as blocks read them with get_secret_value. Names
only are listed; a value is never printed, and is read from standard input or a hidden
prompt (--value is for scripts, and stays in the shell's history).
"""
import json
import sys
from typing import Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import close_names, error

secrets_app = typer.Typer(
    cls=ProjectCommands, help="List, set and delete a project's secrets.")
app.add_typer(secrets_app, name='secrets')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
NAME = typer.Argument(..., help='the secret\'s name, as blocks ask for it.')
VALUE = typer.Option(None, '--value', help='the value (it stays in the shell\'s history: '
                     'prefer standard input or the prompt).')
YES = typer.Option(False, '--yes', help='delete without asking.')
JSON_OUTPUT = typer.Option(False, '--json', help='print JSON (names and times) instead of a '
                           'table.')


def _setup(project_path: str, command: str) -> str:
    from mage_ai.cli.triggers import _setup as setup

    return setup(project_path, command)


def _stored(project_path: str):
    """(readable, unreadable): this project's secrets, by whether its key opens them."""
    from mage_ai.data_preparation.models.project import Project
    from mage_ai.data_preparation.shared.secrets import get_valid_secrets_for_repo
    from mage_ai.orchestration.db.models.secrets import Secret

    repo_names = Project().repo_path_for_database_query('secrets')
    readable = get_valid_secrets_for_repo(repo_names)
    ids = {secret.id for secret in readable}
    unreadable = [secret for secret in Secret.query.filter(Secret.repo_name.in_(repo_names))
                  if secret.id not in ids]
    return readable, unreadable


@secrets_app.command('list')
def list_secrets(project_path: str = PROJECT, as_json: bool = JSON_OUTPUT):
    """List the project's secrets by name, with when each was set. Values are not shown."""
    project_path = _setup(project_path, 'secrets list')
    readable, unreadable = _stored(project_path)
    rows = sorted(readable, key=lambda secret: secret.name)
    if as_json:
        typer.echo(json.dumps(dict(
            secrets=[dict(name=s.name, updated_at=_iso(s.updated_at or s.created_at))
                     for s in rows],
            unreadable=len(unreadable),
        ), indent=2))
        return
    if not rows:
        typer.echo('No secrets: mage secrets set <project> <name> adds one.')
    else:
        width = max(len('NAME'), *(len(s.name) for s in rows))
        typer.echo(f'{"NAME":<{width}}  SET AT')
        for secret in rows:
            typer.echo(f'{secret.name:<{width}}  {_iso(secret.updated_at or secret.created_at)}')
    if unreadable:
        typer.echo(f'{len(unreadable)} more secrets of this project were written with another '
                   'key (another secrets folder) and cannot be read with this one.', err=True)


def _iso(value) -> str:
    return value.strftime('%Y-%m-%dT%H:%M:%SZ') if value else ''


def _value(name: str, value: Optional[str], command: str) -> str:
    if value is not None:
        typer.echo('The value given with --value stays in the shell\'s history; standard '
                   'input or the prompt does not.', err=True)
        return value
    if not sys.stdin.isatty():
        text = sys.stdin.read()
        # A value piped with echo ends with a newline that is not part of it.
        return text[:-1] if text.endswith('\n') else text
    return typer.prompt(f'Value of {name}', hide_input=True)


@secrets_app.command('set')
def set_secret(project_path: str = PROJECT, name: str = NAME, value: Optional[str] = VALUE):
    """
    Set a secret: the value from standard input (echo "$TOKEN" | mage secrets set ...), the
    hidden prompt, or --value. A secret of the same name is replaced.
    """

    command = 'secrets set'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.data_preparation.shared.secrets import create_secret, delete_secret

    if not name.strip() or name != name.strip():
        error(f'{name!r} is not a name: no spaces around it, and not empty.', command)
        raise typer.Exit(code=2)
    secret_value = _value(name, value, command)
    if secret_value == '':
        error(f'The value of {name} is empty; nothing was set.', command)
        raise typer.Exit(code=2)
    readable, _ = _stored(project_path)
    replaced = any(secret.name == name for secret in readable)
    try:
        if replaced:
            delete_secret(name, suppress_warning=True)
        create_secret(name, secret_value)
    except Exception as problem:
        error(f'{name} was not set: {_e(str(problem))}', command)
        raise typer.Exit(code=1)
    typer.echo(f'{"Replaced" if replaced else "Set"} secret {name} ({len(secret_value)} '
               'characters).')


@secrets_app.command('delete')
def delete_secret_command(project_path: str = PROJECT, name: str = NAME, yes: bool = YES):
    """Delete a secret. Blocks that read it fail until it is set again."""

    command = 'secrets delete'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.data_preparation.shared.secrets import delete_secret

    readable, _ = _stored(project_path)
    names = [secret.name for secret in readable]
    if name not in names:
        close = close_names(name, names)
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No secret {name}.{suggestion} mage secrets list shows them.', command)
        raise typer.Exit(code=4)
    if not yes and not typer.confirm(f'Delete secret {name}? Blocks that read it will fail.'):
        raise typer.Exit(code=1)
    delete_secret(name, suppress_warning=True)
    typer.echo(f'Deleted secret {name}.')
