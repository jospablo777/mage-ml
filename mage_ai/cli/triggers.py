"""
`mage triggers`: a project's triggers from the terminal (CLI3). list and show read them;
on, off and run change them through the same code as the API (PipelineScheduleResource,
PipelineRunResource), so a trigger defined in triggers.yaml is updated there too and a run
starts as the UI's Run now starts it.

The Rust front end (rust/mageml_cli) answers list and show itself, without Python, with
the same output; these are its fallback and the reference its tests compare it with.
"""
import json
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import close_names, error

triggers_app = typer.Typer(
    cls=ProjectCommands, help='List, show, turn on and off, and run triggers.')
app.add_typer(triggers_app, name='triggers')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
PIPELINE_FILTER = typer.Option(None, '--pipeline', help="only this pipeline's triggers.")
STATUS_FILTER = typer.Option(None, '--status', help='only active or inactive triggers.')
TYPE_FILTER = typer.Option(None, '--type', help='only triggers of this type: time, api, event '
                           'or after_run.')
JSON_OUTPUT = typer.Option(False, '--json', help='print JSON (documented keys) instead of a '
                           'table.')
TRIGGERS = typer.Argument(..., help='triggers by id, or by name (with --pipeline when two '
                          'pipelines share it).')
TRIGGER = typer.Argument(..., help='the trigger, by id or by name.')
YES = typer.Option(False, '--yes', help='change several triggers without asking.')
VARIABLES = typer.Option(None, '--var', help='a run variable, key=value (repeatable).')


def _setup(project_path: str, command: str = 'triggers list') -> str:
    from mage_ai.settings.repo import set_repo_path
    from mage_ai.shared.import_path import add_project_to_sys_path

    project_path = os.path.realpath(project_path)
    if not os.path.isdir(project_path):
        error(f'No project at {project_path}.', command)
        raise typer.Exit(code=4)
    set_repo_path(project_path)
    add_project_to_sys_path(project_path)
    # Importing the models binds the database of the project set above.
    import logging

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager

    # A project whose server never started has a database without tables: creating a
    # trigger failed with SQLAlchemy's traceback (I-1035). Its tables, as the server and
    # mage run make them (a no-op when they are current).
    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    return project_path


def _iso(value: Optional[datetime]) -> Optional[str]:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _in_code(project_path: str, pipeline_uuid: str) -> List[str]:
    """Names of the triggers in the pipeline's triggers.yaml."""
    import yaml

    path = os.path.join(project_path, 'pipelines', pipeline_uuid, 'triggers.yaml')
    try:
        with open(path, encoding='utf-8') as file:
            content = yaml.safe_load(file) or {}
    except (OSError, yaml.YAMLError):
        return []
    return [str(t.get('name')) for t in (content.get('triggers') or [])
            if isinstance(t, dict) and t.get('name')]


def describe(schedule, project_path: str, now: Optional[datetime] = None,
             code_names: Optional[Dict[str, List[str]]] = None) -> Dict:
    """A trigger as `mage triggers list --json` prints it. The Rust CLI prints the same."""
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    last = (PipelineRun.query.filter(PipelineRun.pipeline_schedule_id == schedule.id)
            .order_by(PipelineRun.id.desc()).first())
    names = (code_names or {}).get(schedule.pipeline_uuid)
    if names is None:
        names = _in_code(project_path, schedule.pipeline_uuid)
    status = str(schedule.status.value if schedule.status else '')
    schedule_type = str(schedule.schedule_type.value if schedule.schedule_type else '')
    next_run = None
    if status == 'active' and schedule_type == 'time' and schedule.schedule_interval:
        try:
            next_run = _iso(schedule.next_execution_date(now=now))
        except Exception:
            next_run = None
    return dict(
        id=schedule.id,
        name=schedule.name,
        pipeline=schedule.pipeline_uuid,
        type=schedule_type,
        schedule=schedule.schedule_interval,
        status=status,
        start_time=_iso(schedule.start_time),
        next_run=next_run,
        last_run=None if last is None else dict(
            id=last.id,
            status=str(last.status.value if last.status else ''),
            execution_date=_iso(last.execution_date),
            completed_at=_iso(last.completed_at),
        ),
        in_code=schedule.name in names,
        description=schedule.description,
    )


def _select(project_path: str, pipeline: Optional[str] = None, status: Optional[str] = None,
            schedule_type: Optional[str] = None):
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    query = PipelineSchedule.repo_query
    if pipeline:
        query = query.filter(PipelineSchedule.pipeline_uuid == pipeline)
    found = query.order_by(PipelineSchedule.pipeline_uuid, PipelineSchedule.name,
                           PipelineSchedule.id).all()
    if status:
        found = [s for s in found if s.status and s.status.value == status]
    if schedule_type:
        found = [s for s in found if s.schedule_type and s.schedule_type.value == schedule_type]
    return found


def _check_choice(value: Optional[str], choices, name: str,
                  command: str = 'triggers list') -> None:
    if value is not None and value not in choices:
        error(f'{name} is one of {", ".join(choices)}, not {value}.', command)
        raise typer.Exit(code=2)


def table(rows: List[Dict], filtered: bool = False) -> str:
    """The list as a table; shared wording with the Rust CLI's (tests compare them)."""
    if not rows:
        if filtered:
            return 'No triggers match the filters.\n'
        return ("No triggers in this project. Make one on a pipeline's Triggers page, or in "
                'pipelines/<pipeline>/triggers.yaml.\n')
    headers = ['ID', 'PIPELINE', 'NAME', 'TYPE', 'SCHEDULE', 'STATUS', 'NEXT RUN', 'LAST RUN']
    lines = []
    for row in rows:
        last = row['last_run']
        lines.append([
            str(row['id']), row['pipeline'] or '', row['name'] or '', row['type'],
            row['schedule'] or '', row['status'],
            (row['next_run'] or '').replace('T', ' ').replace('Z', ''),
            f'{last["status"]} (run {last["id"]})' if last else '',
        ])
    widths = [max(len(h), *(len(line[i]) for line in lines)) for i, h in enumerate(headers)]
    out = ['  '.join(h.ljust(w) for h, w in zip(headers, widths)).rstrip()]
    for line in lines:
        out.append('  '.join(c.ljust(w) for c, w in zip(line, widths)).rstrip())
    return '\n'.join(out) + '\n'


@triggers_app.command('list')
def list_triggers(
    project_path: str = PROJECT,
    pipeline: Optional[str] = PIPELINE_FILTER,
    status: Optional[str] = STATUS_FILTER,
    schedule_type: Optional[str] = TYPE_FILTER,
    as_json: bool = JSON_OUTPUT,
):
    """
    List a project's triggers: pipeline, name, type, schedule, status, next run (active time
    triggers) and the last run's status.
    """
    _check_choice(status, ('active', 'inactive'), '--status')
    _check_choice(schedule_type, ('time', 'api', 'event', 'after_run'), '--type')
    project_path = _setup(project_path)
    found = _select(project_path, pipeline, status, schedule_type)
    code = {}
    rows = []
    for schedule in found:
        if schedule.pipeline_uuid not in code:
            code[schedule.pipeline_uuid] = _in_code(project_path, schedule.pipeline_uuid)
        rows.append(describe(schedule, project_path, code_names=code))
    if as_json:
        typer.echo(json.dumps(dict(triggers=rows), indent=2, ensure_ascii=False))
    else:
        typer.echo(table(rows, filtered=bool(pipeline or status or schedule_type)), nl=False)


def _find(project_path: str, key: str, pipeline: Optional[str],
          command: str = 'triggers show'):
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    query = PipelineSchedule.repo_query
    if key.isdigit():
        found = query.filter(PipelineSchedule.id == int(key)).all()
    else:
        found = query.filter(PipelineSchedule.name == key).all()
    if pipeline:
        found = [s for s in found if s.pipeline_uuid == pipeline]
    if not found:
        close = close_names(key, [s.name for s in PipelineSchedule.repo_query.all()])
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No trigger {key}' + (f' in pipeline {pipeline}' if pipeline else '')
              + f'.{suggestion} mage triggers list shows them.', command)
        raise typer.Exit(code=4)
    if len(found) > 1:
        pipelines = ', '.join(sorted({s.pipeline_uuid for s in found}))
        error(f'{len(found)} triggers are named {key} (pipelines {pipelines}): give '
              '--pipeline or the id.', command)
        raise typer.Exit(code=2)
    return found[0]


@triggers_app.command('show')
def show_trigger(
    project_path: str = PROJECT,
    trigger: str = TRIGGER,
    pipeline: Optional[str] = PIPELINE_FILTER,
    as_json: bool = JSON_OUTPUT,
):
    """Show one trigger: its schedule, status, next run, last run and whether it is in code."""
    project_path = _setup(project_path, 'triggers show')
    row = describe(_find(project_path, trigger, pipeline), project_path)
    if as_json:
        typer.echo(json.dumps(row, indent=2, ensure_ascii=False))
        return
    typer.echo(show_text(row), nl=False)


def show_text(row: Dict) -> str:
    last = row['last_run']
    pairs = [
        ('Trigger', f'{row["name"]} (id {row["id"]})'),
        ('Pipeline', row['pipeline']),
        ('Type', row['type']),
        ('Schedule', row['schedule'] or ''),
        ('Status', row['status']),
        ('Start time', row['start_time'] or ''),
        ('Next run', row['next_run'] or ''),
        ('Last run', f'{last["status"]} (run {last["id"]}, execution date '
                     f'{last["execution_date"]})' if last else 'none'),
        ('Defined in', 'triggers.yaml and the database' if row['in_code'] else 'the database'),
    ]
    if row['description']:
        pairs.append(('Description', row['description']))
    return ''.join(f'{key + ":":<12} {value}\n' for key, value in pairs)


def _set_status(project_path: str, keys: List[str], pipeline: Optional[str], status: str,
                yes: bool) -> None:
    command = 'triggers on' if status == 'active' else 'triggers off'

    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.api.resources.PipelineScheduleResource import PipelineScheduleResource

    schedules = [_find(project_path, key, pipeline, command) for key in keys]
    if len(schedules) > 1 and not yes:
        names = ', '.join(f'{s.pipeline_uuid}/{s.name}' for s in schedules)
        if not typer.confirm(f'Turn {status == "active" and "on" or "off"} {len(schedules)} '
                             f'triggers ({names})?'):
            raise typer.Exit(code=1)
    for schedule in schedules:
        before = schedule.status.value if schedule.status else ''
        if before == status:
            typer.echo(f'{schedule.pipeline_uuid}/{schedule.name} is already {status}.')
            continue
        # The API's update: last_enabled_at, triggers.yaml, compilation for active ones.
        PipelineScheduleResource(schedule, None).update(dict(status=status))
        typer.echo(f'{schedule.pipeline_uuid}/{schedule.name}: {before} -> {status}.')


@triggers_app.command('on')
def turn_on(
    project_path: str = PROJECT,
    triggers: List[str] = TRIGGERS,
    pipeline: Optional[str] = PIPELINE_FILTER,
    yes: bool = YES,
):
    """Turn triggers on (active): the scheduler runs them from its next pass."""
    _set_status(project_path, triggers, pipeline, 'active', yes)


@triggers_app.command('off')
def turn_off(
    project_path: str = PROJECT,
    triggers: List[str] = TRIGGERS,
    pipeline: Optional[str] = PIPELINE_FILTER,
    yes: bool = YES,
):
    """Turn triggers off (inactive): no new runs start; runs in progress go on."""
    _set_status(project_path, triggers, pipeline, 'inactive', yes)


@triggers_app.command('run')
def run_now(
    project_path: str = PROJECT,
    trigger: str = TRIGGER,
    pipeline: Optional[str] = PIPELINE_FILTER,
    var: Optional[List[str]] = VARIABLES,
):
    """
    Start a run of the trigger now, as the UI's Run now does. The server's scheduler runs it;
    `mage runs show` follows it.
    """
    from mage_ai.api.errors import ApiError
    from mage_ai.cli.utils import parse_var_options

    project_path = _setup(project_path, 'triggers run')

    # Imported once the project is set: they open its database.
    from mage_ai.api.resources.PipelineRunResource import PipelineRunResource

    schedule = _find(project_path, trigger, pipeline, 'triggers run')
    try:
        variables = parse_var_options(var) if var else {}
    except ValueError as problem:
        error(str(problem), 'triggers run')
        raise typer.Exit(code=2)
    payload = dict(pipeline_schedule_id=schedule.id, pipeline_uuid=schedule.pipeline_uuid,
                   variables=variables)
    try:
        resource = PipelineRunResource.create(payload, None, parent_model=schedule)
    except ApiError as problem:
        message = (problem.to_dict() if hasattr(problem, 'to_dict') else {}).get('message') \
            or str(problem)
        error(f'The run was not created: {_e(message)}', 'triggers run')
        raise typer.Exit(code=1)
    run = resource.model
    typer.echo(f'Run {run.id} of {schedule.pipeline_uuid} created ({run.status.value}); the '
               "server's scheduler starts it.")


NAME = typer.Option(None, '--name', help='the trigger\'s name, unique in its pipeline.')
SCHEDULE = typer.Option(None, '--schedule', help='how often: @once, @hourly, @daily, @weekly, '
                        '@monthly, @always_on, or a cron of five fields ("0 6 * * *").')
TRIGGER_TYPE = typer.Option('time', '--type', help='time (on a schedule), api (by a request '
                            'to its URL) or event.')
START = typer.Option(None, '--start', help='the first run time, "2026-12-09 06:00" (UTC); '
                     'now when not given.')
STATUS = typer.Option('inactive', '--status', help='active or inactive (the default: turn it '
                      'on with mage triggers on).')
DESCRIPTION = typer.Option(None, '--description', help='what the trigger is for.')
LANDING = typer.Option(None, '--landing-time/--no-landing-time', help='for @hourly to '
                       '@monthly: finish runs by the schedule\'s time instead of starting at it.')
NEW_NAME = typer.Option(None, '--name', help='a new name.')
NEW_VARIABLES = typer.Option(None, '--var', help='a run variable, key=value (repeatable); the '
                             'given ones replace the trigger\'s variables.')
FROM_FILE = typer.Option(None, '--file', help='a YAML file of triggers in the form of '
                         'triggers.yaml (triggers: [{name, schedule_type, ...}]).')


def _start_time(text: Optional[str], command: str) -> datetime:
    if not text:
        return datetime.now(tz=timezone.utc).replace(second=0, microsecond=0)
    try:
        value = datetime.fromisoformat(text.strip().replace('Z', '+00:00'))
    except ValueError:
        error(f'--start {text!r} is not a time: write "2026-12-09 06:00" (UTC) or ISO 8601.',
              command)
        raise typer.Exit(code=2)
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _checked_interval(schedule: Optional[str], command: str) -> Optional[str]:
    """The model's own check, before anything is written."""
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    try:
        return PipelineSchedule().validate_schedule_interval('schedule_interval', schedule)
    except Exception as problem:
        error(str(problem), command)
        raise typer.Exit(code=2)


def _created(resource) -> None:
    schedule = resource.model
    when = describe(schedule, schedule.repo_path or '')
    typer.echo(
        f'Created trigger {schedule.pipeline_uuid}/{schedule.name} (id {schedule.id}, '
        f'{schedule.schedule_type.value}, {schedule.schedule_interval or "no schedule"}, '
        f'{schedule.status.value})'
        + (f'; next run {when["next_run"]}' if when.get('next_run') else '') + '.'
    )
    if schedule.status.value != 'active':
        typer.echo(f'It is inactive: mage triggers on <project> {schedule.id} starts it.')


def _create(payload: Dict, pipeline, command: str):
    from mage_ai.api.errors import ApiError
    from mage_ai.api.resources.PipelineScheduleResource import PipelineScheduleResource
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    exists = PipelineSchedule.repo_query.filter(
        PipelineSchedule.pipeline_uuid == pipeline.uuid,
        PipelineSchedule.name == payload['name'],
    ).first()
    if exists:
        error(f'Pipeline {pipeline.uuid} has a trigger {payload["name"]} (id {exists.id}); '
              f'mage triggers edit changes it.', command)
        raise typer.Exit(code=2)
    try:
        return PipelineScheduleResource.create(payload, None, parent_model=pipeline)
    except ApiError as problem:
        message = (problem.to_dict() if hasattr(problem, 'to_dict') else {}).get('message') \
            or str(problem)
        error(f'The trigger was not created: {_e(message)}', command)
        raise typer.Exit(code=1)
    except Exception as problem:
        error(f'The trigger was not created: {_e(str(problem))}', command)
        raise typer.Exit(code=1)


@triggers_app.command('create')
def create_trigger(
    project_path: str = PROJECT,
    pipeline_uuid: str = typer.Argument(..., help='the pipeline the trigger runs.'),
    name: Optional[str] = NAME,
    schedule: Optional[str] = SCHEDULE,
    trigger_type: str = TRIGGER_TYPE,
    start: Optional[str] = START,
    status: str = STATUS,
    var: Optional[List[str]] = VARIABLES,
    description: Optional[str] = DESCRIPTION,
    landing_time: Optional[bool] = LANDING,
    from_file: Optional[str] = FROM_FILE,
):
    """
    Create a trigger for a pipeline from options, or every trigger of a YAML file in the form
    of triggers.yaml. It is created inactive unless --status active: mage triggers on starts
    it. The API's checks apply (the cron, run variables, after-run loops).
    """
    from mage_ai.cli.utils import parse_var_options

    command = 'triggers create'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.data_preparation.models.pipeline import Pipeline

    try:
        pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path)
    except Exception:
        close = close_names(pipeline_uuid, Pipeline.get_all_pipelines(project_path))
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No pipeline {pipeline_uuid}.{suggestion} mage pipelines list shows them.',
              command)
        raise typer.Exit(code=4)

    if from_file:
        _create_from_file(from_file, pipeline, project_path, command)
        return
    if not name:
        error('--name is required (or --file with triggers).', command)
        raise typer.Exit(code=2)
    _check_choice(trigger_type, ('time', 'api', 'event'), '--type', command)
    _check_choice(status, ('active', 'inactive'), '--status', command)
    if trigger_type == 'time' and not schedule:
        error('A time trigger needs --schedule, such as @daily or "0 6 * * *".', command)
        raise typer.Exit(code=2)
    if trigger_type != 'time' and schedule:
        error(f'An {trigger_type} trigger runs without a schedule; leave out --schedule.',
              command)
        raise typer.Exit(code=2)
    try:
        variables = parse_var_options(var) if var else {}
    except ValueError as problem:
        error(str(problem), command)
        raise typer.Exit(code=2)
    payload = dict(
        name=name,
        schedule_type=trigger_type,
        schedule_interval=_checked_interval(schedule, command),
        start_time=_start_time(start, command) if trigger_type == 'time' else None,
        status=status,
        variables=variables,
        description=description,
        settings=dict(landing_time_enabled=True) if landing_time else {},
    )
    _created(_create(payload, pipeline, command))


def _create_from_file(path: str, pipeline, project_path: str, command: str) -> None:
    from mage_ai.data_preparation.models.triggers import load_trigger_configs

    try:
        content = open(os.path.expanduser(path), encoding='utf-8').read()
    except OSError as problem:
        error(f'{path}: {problem.strerror}', command)
        raise typer.Exit(code=2)
    try:
        triggers = load_trigger_configs(
            content, pipeline_uuid=pipeline.uuid, repo_path=project_path,
            raise_exception=True,
        )
    except Exception as problem:
        error(f'{path} is not a triggers file: {_e(str(problem))}', command)
        raise typer.Exit(code=2)
    if not triggers:
        error(f'{path} has no triggers (triggers: [{{name: ..., schedule_type: ...}}]).',
              command)
        raise typer.Exit(code=2)
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    # Checked whole before anything is written: none of the file's triggers is created
    # unless all can be.
    names = [trigger.name for trigger in triggers]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        error(f'{path} names {", ".join(repeated)} more than once.', command)
        raise typer.Exit(code=2)
    taken = sorted(
        schedule.name for schedule in PipelineSchedule.repo_query.filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
            PipelineSchedule.name.in_(names),
        )
    )
    if taken:
        error(f'Pipeline {pipeline.uuid} has triggers named {", ".join(taken)}; none was '
              'created. mage triggers edit changes them.', command)
        raise typer.Exit(code=2)
    for trigger in triggers:
        if not trigger.has_valid_schedule_interval:
            error(f'Trigger {trigger.name}: the cron {trigger.schedule_interval!r} is not '
                  'valid.', command)
            raise typer.Exit(code=2)
    for trigger in triggers:
        start = trigger.start_time
        if trigger.schedule_type.value == 'time':
            if isinstance(start, datetime):
                start = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
            else:
                start = _start_time(str(start) if start else None, command)
        payload = dict(
            name=trigger.name,
            schedule_type=trigger.schedule_type.value,
            schedule_interval=trigger.schedule_interval,
            start_time=start,
            status=trigger.status.value if trigger.status else 'inactive',
            variables=trigger.variables or {},
            settings=trigger.settings or {},
            description=trigger.description,
        )
        _created(_create(payload, pipeline, command))


@triggers_app.command('edit')
def edit_trigger(
    project_path: str = PROJECT,
    trigger: str = TRIGGER,
    pipeline: Optional[str] = PIPELINE_FILTER,
    name: Optional[str] = NEW_NAME,
    schedule: Optional[str] = SCHEDULE,
    start: Optional[str] = START,
    var: Optional[List[str]] = NEW_VARIABLES,
    description: Optional[str] = DESCRIPTION,
    landing_time: Optional[bool] = LANDING,
):
    """
    Change a trigger: its name, schedule, first run time, variables, description or landing
    time. Each change is printed before and after; mage triggers on and off change status.
    """
    from mage_ai.api.errors import ApiError
    from mage_ai.cli.utils import parse_var_options

    command = 'triggers edit'
    project_path = _setup(project_path, command)

    # Imported once the project is set: they open its database.
    from mage_ai.api.resources.PipelineScheduleResource import PipelineScheduleResource

    schedule_model = _find(project_path, trigger, pipeline, command)
    payload: Dict = {}
    if name is not None:
        payload['name'] = name
    if schedule is not None:
        if schedule_model.schedule_type.value != 'time':
            error(f'{schedule_model.name} is an {schedule_model.schedule_type.value} trigger: '
                  'it has no schedule.', command)
            raise typer.Exit(code=2)
        payload['schedule_interval'] = _checked_interval(schedule, command)
    if start is not None:
        payload['start_time'] = _start_time(start, command)
    if var:
        try:
            payload['variables'] = parse_var_options(var)
        except ValueError as problem:
            error(str(problem), command)
            raise typer.Exit(code=2)
    if description is not None:
        payload['description'] = description
    if landing_time is not None:
        payload['settings'] = dict(schedule_model.settings or {},
                                   landing_time_enabled=landing_time)
    if not payload:
        error('Nothing to change: give --name, --schedule, --start, --var, --description or '
              '--landing-time.', command)
        raise typer.Exit(code=2)
    before = {key: getattr(schedule_model, key if key != 'settings' else 'settings')
              for key in payload}
    try:
        PipelineScheduleResource(schedule_model, None).update(dict(payload))
    except ApiError as problem:
        message = (problem.to_dict() if hasattr(problem, 'to_dict') else {}).get('message') \
            or str(problem)
        error(f'The trigger was not changed: {_e(message)}', command)
        raise typer.Exit(code=1)
    except Exception as problem:
        error(f'The trigger was not changed: {_e(str(problem))}', command)
        raise typer.Exit(code=1)
    label = f'{schedule_model.pipeline_uuid}/{schedule_model.name}'
    for key, old in before.items():
        new = getattr(schedule_model, key)
        if key == 'settings':
            old, new = [bool((value or {}).get('landing_time_enabled')) for value in (old, new)]
        typer.echo(f'{label} {FIELD_NAMES.get(key, key)}: {_shown(old)} -> {_shown(new)}')


FIELD_NAMES = dict(schedule_interval='schedule', start_time='start', settings='landing time')


def _shown(value) -> str:
    if isinstance(value, datetime):
        return _iso(value) or ''
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, default=str)
    return '' if value is None else str(value)
