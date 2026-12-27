"""Disk use: what MageML keeps on this machine, and cleaning what can go."""
import json
import os
from typing import List, Optional

import typer

from mage_ai.cli.app import OrderCommands, app
from mage_ai.cli.project_argument import is_project

storage_app = typer.Typer(
    cls=OrderCommands,
    help='Disk use: Rust block builds, block environments and the project\'s engine folders, '
         'and what of them can go.',
    pretty_exceptions_show_locals=False,
)
app.add_typer(storage_app, name='storage')

PROJECT = typer.Option(None, '--project', '-p',
                       help='a MageML project, for its engine folders and block outputs too; '
                            'also the first argument. The current folder when it is one.')
OLDER_THAN = typer.Option(14.0, '--older-than', help='days without use after which an item can go.')
EVERYTHING = typer.Option(False, '--all',
                          help='also the dependencies Rust blocks share (they build again).')
AREAS = typer.Option(None, '--area', help='only these areas (repeat): rust_builds, '
                     'environments, project_run, project_triggers, ..., block_outputs, '
                     'run_records.')


def _project(given: Optional[str]) -> Optional[str]:
    """The project given, or the current folder when it is one: its block outputs are what
    takes the most room, and they were left out without a word (F-31)."""
    return given or ('.' if is_project('.') else None)


def _scan(project: Optional[str], older_than: float, everything: bool):
    from mage_ai.system.storage import usage

    if project and not os.path.isdir(project):
        # A wrong path showed the machine's areas and offered `clean --project` for it.
        typer.echo(f'Project {project} does not exist.', err=True)
        raise typer.Exit(code=2)
    return usage.scan(os.path.realpath(project) if project else None, older_than, everything)


@storage_app.command('show')
def storage_show(
    project: Optional[str] = PROJECT,
    older_than: float = OLDER_THAN,
    everything: bool = EVERYTHING,
    as_json: bool = typer.Option(False, '--json', help='print JSON.'),
    items: bool = typer.Option(False, '--items', help='list each area\'s items.'),
):
    """How much room each area takes, and how much of it can go."""
    from mage_ai.system.storage.usage import format_bytes

    given, project = project, _project(project)
    areas = _scan(project, older_than, everything)
    if as_json:
        typer.echo(json.dumps([a.to_dict() for a in areas], indent=2))
        return
    width = max(len(a.title) for a in areas)
    for area in areas:
        typer.echo(f'{area.title:<{width}}  {format_bytes(area.bytes):>9}  can go '
                   f'{format_bytes(area.removable_bytes):>9}  {area.path}')
        if items:
            for item in sorted(area.items, key=lambda i: -i.bytes):
                mark = 'x' if item.removable else ' '
                typer.echo(f'  [{mark}] {format_bytes(item.bytes):>9}  {item.name}  '
                           f'({item.reason})')
    total = sum(a.removable_bytes for a in areas)
    typer.echo(f'\n{format_bytes(total)} can go: mage storage clean'
               + (f' {given}' if given else '')
               + (f' --older-than {older_than:g}' if older_than != 14 else '')
               + (' --all' if everything else ''))
    if project is None:
        typer.echo('The outputs of a project\'s blocks are not counted: mage storage show '
                   '<project> adds them.')


@storage_app.command('clean')
def storage_clean(
    project: Optional[str] = PROJECT,
    older_than: float = OLDER_THAN,
    everything: bool = EVERYTHING,
    area: Optional[List[str]] = AREAS,
    dry_run: bool = typer.Option(False, '--dry-run', help='say what would go; remove nothing.'),
):
    """Removes what can go: what a running build, run or worker holds is left."""
    from mage_ai.system.storage import usage

    project = _project(project)
    areas = _scan(project, older_than, everything)
    known = {a.key for a in areas}
    unknown = sorted(set(area or []) - known)
    if unknown:
        typer.echo(f'No area {", ".join(unknown)}; the areas are {", ".join(sorted(known))}.',
                   err=True)
        raise typer.Exit(code=2)
    report = usage.clean(areas, only=area, dry_run=dry_run,
                         project=os.path.realpath(project) if project else None,
                         older_than_days=older_than)
    verb = 'Would free' if dry_run else 'Freed'
    typer.echo(f'{verb} {usage.format_bytes(report["bytes_freed"])} '
               f'({len(report["removed"])} items).')
    for error in report['errors']:
        typer.echo(f'Could not remove {error}', err=True)
    if report['errors']:
        raise typer.Exit(code=1)
