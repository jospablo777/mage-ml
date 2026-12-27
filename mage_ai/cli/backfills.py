"""
`mage backfills`: run a pipeline for each date of a past range (CLI4). list shows each
backfill with its runs; create makes one from a range and an interval and says how many
runs it holds before anything starts; run starts it and cancel stops it, as the UI's Start
and Cancel do.
"""
import json
from datetime import datetime, timezone
from typing import Dict, List, Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import close_names, error

backfills_app = typer.Typer(
    cls=ProjectCommands, help='List, create, run and cancel backfills.')
app.add_typer(backfills_app, name='backfills')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
BACKFILL = typer.Argument(..., help='the backfill, by id or by name.')
PIPELINE_FILTER = typer.Option(None, '--pipeline', help="only this pipeline's backfills.")
JSON_OUTPUT = typer.Option(False, '--json', help='print JSON (documented keys) instead of a '
                           'table.')
NAME = typer.Option(..., '--name', help='the backfill\'s name.')
START = typer.Option(..., '--start', help='the first execution date, "2026-01-01" or '
                     '"2026-01-01 06:00" (UTC).')
END = typer.Option(..., '--end', help='the last execution date, as --start.')
EVERY = typer.Option('1 day', '--every', help='the interval between dates: a number and a '
                     'unit (second, minute, hour, day, week, month, year), "1 day" by '
                     'default.')
VARIABLES = typer.Option(None, '--var', help='a run variable, key=value (repeatable).')
RUN = typer.Option(False, '--run', help='start it at once (otherwise: mage backfills run).')
UNITS = ('second', 'minute', 'hour', 'day', 'week', 'month', 'year')


def _setup(project_path: str, command: str) -> str:
    from mage_ai.cli.triggers import _setup as setup

    return setup(project_path, command)


def _iso(value: Optional[datetime]) -> str:
    if value is None:
        return ''
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _project_backfills(project_path: str, pipeline: Optional[str] = None):
    """The backfills of the project's pipelines, newest first."""
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db.models.schedules import Backfill

    names = set(Pipeline.get_all_pipelines(project_path))
    query = Backfill.query.filter(Backfill.pipeline_uuid.in_(sorted(names)))
    if pipeline:
        query = query.filter(Backfill.pipeline_uuid == pipeline)
    return query.order_by(Backfill.id.desc()).all()


def row(backfill) -> Dict:
    counts = backfill.pipeline_run_status_counts or {}
    return dict(
        id=backfill.id,
        pipeline=backfill.pipeline_uuid,
        name=backfill.name,
        status=backfill.status.value if backfill.status else 'not started',
        start=_iso(backfill.start_datetime),
        end=_iso(backfill.end_datetime),
        every=(f'{backfill.interval_units} {backfill.interval_type.value}'
               if backfill.interval_type and backfill.interval_units else ''),
        runs={key: value for key, value in sorted(counts.items())},
    )


@backfills_app.command('list')
def list_backfills(project_path: str = PROJECT, pipeline: Optional[str] = PIPELINE_FILTER,
                   as_json: bool = JSON_OUTPUT):
    """List the project's backfills: range, interval, status and their runs by status."""
    project_path = _setup(project_path, 'backfills list')
    rows = [row(backfill) for backfill in _project_backfills(project_path, pipeline)]
    if as_json:
        typer.echo(json.dumps(dict(backfills=rows), indent=2))
        return
    if not rows:
        typer.echo('No backfills: mage backfills create <project> <pipeline> --name ... '
                   '--start ... --end ... makes one.')
        return
    headers = ['ID', 'PIPELINE', 'NAME', 'STATUS', 'FROM', 'TO', 'EVERY', 'RUNS']
    lines = [[str(r['id']), r['pipeline'], r['name'] or '', r['status'], r['start'][:16],
              r['end'][:16], r['every'],
              ', '.join(f'{count} {status}' for status, count in r['runs'].items())]
             for r in rows]
    widths = [max(len(h), *(len(line[i]) for line in lines)) for i, h in enumerate(headers)]
    for line in [headers, *lines]:
        typer.echo('  '.join(cell.ljust(widths[i]) for i, cell in enumerate(line)).rstrip())


def _find(project_path: str, key: str, command: str):
    backfills = _project_backfills(project_path)
    found = [b for b in backfills if str(b.id) == key or b.name == key]
    if not found:
        close = close_names(key, [b.name for b in backfills if b.name])
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No backfill {key}.{suggestion} mage backfills list shows them.', command)
        raise typer.Exit(code=4)
    if len(found) > 1:
        error(f'{len(found)} backfills are named {key}: give its id.', command)
        raise typer.Exit(code=2)
    return found[0]


def _time(text: str, option: str, command: str) -> datetime:
    try:
        value = datetime.fromisoformat(text.strip().replace('Z', '+00:00'))
    except ValueError:
        error(f'{option} {text!r} is not a date: write "2026-01-01" or "2026-01-01 06:00".',
              command)
        raise typer.Exit(code=2)
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _every(text: str, command: str):
    parts = text.split()
    if len(parts) == 1:
        parts = ['1', parts[0]]
    unit = parts[1].rstrip('s') if len(parts) == 2 else ''
    if len(parts) != 2 or not parts[0].isdigit() or int(parts[0]) < 1 or unit not in UNITS:
        error(f'--every {text!r}: a whole number and a unit ({", ".join(UNITS)}), such as '
              '"1 day" or "6 hour".', command)
        raise typer.Exit(code=2)
    return int(parts[0]), unit


def _update(backfill, status: str, command: str) -> None:
    from mage_ai.api.errors import ApiError
    from mage_ai.api.resources.BackfillResource import BackfillResource

    try:
        BackfillResource(backfill, None).update(dict(status=status))
    except ApiError as problem:
        message = (problem.to_dict() if hasattr(problem, 'to_dict') else {}).get('message') \
            or str(problem)
        error(f'Backfill {backfill.name}: {_e(message)}', command)
        raise typer.Exit(code=1)


@backfills_app.command('create')
def create_backfill(
    project_path: str = PROJECT,
    pipeline_uuid: str = typer.Argument(..., help='the pipeline to run for each date.'),
    name: str = NAME,
    start: str = START,
    end: str = END,
    every: str = EVERY,
    var: Optional[List[str]] = VARIABLES,
    run: bool = RUN,
):
    """
    Create a backfill: a run of the pipeline for each date from --start to --end, every
    --every. It says how many runs that is; --run starts them, otherwise mage backfills run
    does. Each run gets the date as execution_date (and ds, hr) in its variables.
    """
    from mage_ai.cli.utils import parse_var_options

    command = 'backfills create'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.api.resources.BackfillResource import BackfillResource
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.backfills.service import BackfillError, preview_run_dates
    from mage_ai.orchestration.db.models.schedules import Backfill

    try:
        pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path)
    except Exception:
        close = close_names(pipeline_uuid, Pipeline.get_all_pipelines(project_path))
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No pipeline {pipeline_uuid}.{suggestion} mage pipelines list shows them.',
              command)
        raise typer.Exit(code=4)
    start_at, end_at = _time(start, '--start', command), _time(end, '--end', command)
    if end_at < start_at:
        error(f'--end ({end}) comes before --start ({start}).', command)
        raise typer.Exit(code=2)
    units, unit = _every(every, command)
    try:
        variables = parse_var_options(var) if var else {}
    except ValueError as problem:
        error(str(problem), command)
        raise typer.Exit(code=2)
    fields = dict(name=name, start_datetime=start_at, end_datetime=end_at,
                  interval_type=Backfill.IntervalType(unit), interval_units=units,
                  variables=variables)
    try:
        # The dates first, without writing anything: a range past the limit is refused
        # before the backfill exists.
        dates = preview_run_dates(Backfill(pipeline_uuid=pipeline.uuid, **fields))
    except BackfillError as problem:
        error(str(problem), command)
        raise typer.Exit(code=2)
    resource = BackfillResource.create(fields, None, parent_model=pipeline)
    backfill = resource.model
    first, last = (dates[0]['execution_date'], dates[-1]['execution_date']) if dates else ('', '')
    typer.echo(f'Created backfill {backfill.name} (id {backfill.id}) of {pipeline.uuid}: '
               f'{len(dates)} runs, {first[:16]} to {last[:16]}, every {units} {unit}.')
    if run:
        _update(backfill, Backfill.Status.INITIAL.value, command)
        typer.echo("Started: the server's scheduler runs them; mage backfills list follows.")
    else:
        typer.echo(f'Not started: mage backfills run <project> {backfill.id} starts it.')


@backfills_app.command('run')
def run_backfill(project_path: str = PROJECT, backfill: str = BACKFILL):
    """Start a backfill: its runs are created, and the server's scheduler runs them."""

    command = 'backfills run'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.orchestration.db.models.schedules import Backfill

    found = _find(project_path, backfill, command)
    if found.status is not None and found.status != Backfill.Status.CANCELLED:
        error(f'Backfill {found.name} is {found.status.value}: it ran already.', command)
        raise typer.Exit(code=2)
    _update(found, Backfill.Status.INITIAL.value, command)
    created = len(found.pipeline_runs)
    typer.echo(f'Started backfill {found.name}: {created} runs; the server\'s scheduler runs '
               'them.')


@backfills_app.command('cancel')
def cancel_backfill_command(project_path: str = PROJECT, backfill: str = BACKFILL):
    """Cancel a backfill: its runs not yet finished are cancelled; finished ones stay."""

    command = 'backfills cancel'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.orchestration.db.models.schedules import Backfill

    found = _find(project_path, backfill, command)
    if found.status == Backfill.Status.CANCELLED:
        typer.echo(f'Backfill {found.name} is already cancelled.')
        return
    _update(found, Backfill.Status.CANCELLED.value, command)
    typer.echo(f'Cancelled backfill {found.name}.')
