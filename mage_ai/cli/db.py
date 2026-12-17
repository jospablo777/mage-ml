"""MageML's metadata database: copying it to another (SQLite to PostgreSQL, I-1089)."""
import os
from typing import Optional

import typer

from mage_ai.cli.app import OrderCommands, app

db_app = typer.Typer(
    cls=OrderCommands,
    help="MageML's metadata database (runs, triggers, users, secrets): copy it to another.",
    pretty_exceptions_show_locals=False,
)
app.add_typer(db_app, name='db')


@db_app.command('copy')
def db_copy(
    project_path: str = typer.Argument('.', help='the MageML project (the current folder by '
                                                  'default).'),
    to: str = typer.Option(..., '--to', help='the database to copy into, as a SQLAlchemy URL '
                                             '(postgresql+psycopg2://user:pass@host/db); '
                                             'it must be empty.'),
    source: Optional[str] = typer.Option(None, '--from', help='the database to copy from; '
                                                              "the project's by default."),
):
    """
    Copy the project's metadata database (runs, triggers, users, roles, secrets) into an
    empty one, such as PostgreSQL when the project outgrows SQLite. Stop the server and the
    scheduler first: writes during the copy are not copied. Then set
    MAGE_DATABASE_CONNECTION_URL to the new database.
    """
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    if not os.path.isdir(project_path):
        typer.echo(f'Project {project_path} does not exist.', err=True)
        raise typer.Exit(code=2)
    # The package opens the metadata database of the project set when it is imported.
    set_repo_path(project_path)
    from mage_ai.orchestration.db.copy import CopyError, copy_database
    if source is None:
        from mage_ai.orchestration.db import db_connection_url

        source = db_connection_url
    typer.echo(f'Copying {_shown(source)} into {_shown(to)}.')
    try:
        copied = copy_database(source, to, say=typer.echo)
    except CopyError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    typer.echo(f'Copied {sum(copied.values())} rows in {len(copied)} tables; the counts match. '
               'Set MAGE_DATABASE_CONNECTION_URL to the new database and start the server.')


def _shown(url: str) -> str:
    """The URL without its password."""
    from sqlalchemy.engine import make_url

    try:
        return make_url(url).render_as_string(hide_password=True)
    except Exception:
        return url.split('@')[-1]
