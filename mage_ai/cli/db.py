"""
MageML's metadata database: copying it to another (SQLite to PostgreSQL, I-1089), and
re-pointing a project's rows after it moved to another path (L-285).
"""
import os
from typing import Optional

import typer

from mage_ai.cli.app import OrderCommands, app

db_app = typer.Typer(
    cls=OrderCommands,
    help="MageML's metadata database (runs, triggers, users, secrets): copy it to another, "
         're-point a moved project.',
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


@db_app.command('repoint')
def db_repoint(
    project_path: str = typer.Argument('.', help='the MageML project at its new path (the '
                                                  'current folder by default).'),
    old_path: str = typer.Option(..., '--from', help='the path the triggers, secrets and jobs '
                                                     "are kept under, as the server's warning "
                                                     'names it.'),
    dry_run: bool = typer.Option(False, '--dry-run', help='print what would move, change '
                                                          'nothing.'),
    as_json: bool = typer.Option(False, '--json', help='print JSON (triggers, secrets, jobs, '
                                                       'duplicates_removed) instead of text.'),
):
    """
    Re-point a project's triggers, secrets and jobs to where the project is now, after a
    restore or a move to another path. The metadata database keeps them under the path the
    project had, so at a new path the project sees none of them. A server re-points them at
    start when the old path no longer holds the project; this command is for the other
    cases its warning names. Stop the server first: the command refuses while a server holds
    the scheduler lease. A trigger made again at the new path since (same pipeline and name)
    is removed when it has no runs, and the old one, which has the run history, is kept; one
    with runs, or a secret set under both paths, stops the command with a list. Exits 0 when
    re-pointed, 1 when such a clash stopped it, 2 when a server runs or the project is
    missing.
    """
    import json

    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    if not os.path.isdir(project_path):
        typer.echo(f'Project {project_path} does not exist.', err=True)
        raise typer.Exit(code=2)
    set_repo_path(project_path)
    # Importing the models binds the database of the project set above.
    import logging

    from mage_ai.orchestration import scheduler_lease
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager
    from mage_ai.orchestration.db.project_location import (
        RepointError,
        project_uuid_at,
        record,
        repoint,
    )

    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    if not dry_run:
        holder = scheduler_lease.live_holder()
        if holder:
            typer.echo(f'A MageML server runs this project (it holds the scheduler lease: '
                       f'{holder}). Stop it, then run the command again.', err=True)
            raise typer.Exit(code=2)
    try:
        moved = repoint(old_path, project_path, dry_run=dry_run)
    except RepointError as error:
        typer.echo('Nothing was re-pointed:', err=True)
        for problem in error.problems:
            typer.echo(f'  - {problem}', err=True)
        raise typer.Exit(code=1)
    if not dry_run:
        uuid = project_uuid_at(project_path)
        if uuid:
            record(uuid, project_path)
    if as_json:
        typer.echo(json.dumps(dict(moved.as_dict(), dry_run=dry_run, project=project_path,
                                   old_path=old_path)))
        return
    verb = 'Would re-point' if dry_run else 'Re-pointed'
    typer.echo(f'{verb} {moved} from {old_path} to {project_path}.')


def _shown(url: str) -> str:
    """The URL without its password."""
    from sqlalchemy.engine import make_url

    try:
        return make_url(url).render_as_string(hide_password=True)
    except Exception:
        return url.split('@')[-1]
