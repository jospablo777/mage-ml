"""
`mage runs` and `mage logs`: a project's pipeline runs and their logs from the terminal
(CLI4). list, show and logs read; cancel and retry change runs through the same code as the
API (PipelineRunResource), so a cancel stops the run's jobs and a retry resets its blocks as
the UI's buttons do.

The Rust front end (rust/mageml_cli) answers list, show and logs itself, with the same
output; these are its fallback and the reference its tests compare it with.
"""
import glob
import json
import math
import os
import re
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import error
from mage_ai.cli.triggers import _iso, _setup

runs_app = typer.Typer(
    cls=ProjectCommands, help='List and show pipeline runs; cancel and retry them.')
app.add_typer(runs_app, name='runs')

RUN_STATUSES = ('initial', 'running', 'completed', 'failed', 'cancelled')
FINISHED = ('completed', 'failed', 'cancelled')
LEVELS = ('debug', 'info', 'warning', 'error', 'critical')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
RUN = typer.Argument(..., help='the pipeline run id (mage runs list).')
JSON_OUTPUT = typer.Option(False, '--json', help='print JSON (documented keys) instead of '
                           'text.')


def _value(enum) -> str:
    return str(enum.value if hasattr(enum, 'value') else (enum or ''))


def duration(seconds: Optional[float]) -> str:
    """12s, 1m 05s, 2h 03m."""
    if seconds is None or seconds < 0:
        return ''
    seconds = int(seconds)
    if seconds < 60:
        return f'{seconds}s'
    if seconds < 3600:
        return f'{seconds // 60}m {seconds % 60:02d}s'
    return f'{seconds // 3600}h {seconds % 3600 // 60:02d}m'


def _seconds(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    if start is None or end is None:
        return None
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    return (end - start).total_seconds()


def _in_project(project_path: str, run, schedule) -> bool:
    """A run of this project: its trigger's, or, without a trigger (mage run), its
    pipeline's folder is here."""
    from mage_ai.orchestration.db.models.schedules import repo_path_forms

    if schedule is not None:
        return schedule.repo_path is None or schedule.repo_path in repo_path_forms(project_path)
    return os.path.isdir(os.path.join(project_path, 'pipelines', run.pipeline_uuid or ''))


def describe_run(run, schedule, block_runs: List) -> Dict:
    counts = {}
    for block_run in block_runs:
        status = _value(block_run.status)
        counts[status] = counts.get(status, 0) + 1
    return dict(
        id=run.id,
        pipeline=run.pipeline_uuid,
        trigger=None if schedule is None else dict(id=schedule.id, name=schedule.name),
        status=_value(run.status),
        execution_date=_iso(run.execution_date),
        started_at=_iso(run.started_at),
        completed_at=_iso(run.completed_at),
        duration_seconds=None if _seconds(run.started_at, run.completed_at) is None
        else int(_seconds(run.started_at, run.completed_at)),
        blocks=dict(sorted(counts.items())),
    )


def _blocks_text(blocks: Dict[str, int]) -> str:
    total = sum(blocks.values())
    if not total:
        return ''
    parts = [f'{blocks.get("completed", 0)}/{total} done']
    for status in ('failed', 'running', 'queued', 'upstream_failed', 'cancelled'):
        if blocks.get(status):
            parts.append(f'{blocks[status]} {status.replace("_", " ")}')
    return ', '.join(parts)


def runs_table(rows: List[Dict], filtered: bool = False) -> str:
    if not rows:
        if filtered:
            return 'No runs match the filters.\n'
        return ('No runs in this project yet: mage run <project> <pipeline> runs one, and active '
                'triggers start them on the server.\n')
    headers = ['ID', 'PIPELINE', 'TRIGGER', 'STATUS', 'EXECUTION DATE', 'DURATION', 'BLOCKS']
    lines = [[
        str(row['id']), row['pipeline'] or '', (row['trigger'] or {}).get('name') or '',
        row['status'], (row['execution_date'] or '').replace('T', ' ').replace('Z', ''),
        duration(row['duration_seconds']), _blocks_text(row['blocks']),
    ] for row in rows]
    widths = [max(len(h), *(len(line[i]) for line in lines)) for i, h in enumerate(headers)]
    out = ['  '.join(h.ljust(w) for h, w in zip(headers, widths)).rstrip()]
    out += ['  '.join(c.ljust(w) for c, w in zip(line, widths)).rstrip() for line in lines]
    return '\n'.join(out) + '\n'


def _check_choice(value: Optional[str], choices, name: str, command: str) -> None:
    if value is not None and value not in choices:
        error(f'{name} is one of {", ".join(choices)}, not {value}.', command)
        raise typer.Exit(code=2)


@runs_app.command('list')
def list_runs(
    project_path: str = PROJECT,
    pipeline: Optional[str] = typer.Option(None, '--pipeline', help="only this pipeline's "
                                           'runs.'),
    status: Optional[str] = typer.Option(None, '--status', help='only runs in this status: '
                                         'initial, running, completed, failed or cancelled.'),
    trigger: Optional[int] = typer.Option(None, '--trigger', help="only this trigger's runs "
                                          '(its id).'),
    limit: int = typer.Option(20, '--limit', help='the newest this many runs.'),
    as_json: bool = JSON_OUTPUT,
):
    """
    List a project's pipeline runs, newest first: pipeline, trigger, status, execution date,
    duration and the state of their blocks.
    """
    _check_choice(status, RUN_STATUSES, '--status', 'runs list')
    if limit < 1:
        error('--limit is 1 or more.', 'runs list')
        raise typer.Exit(code=2)
    project_path = _setup(project_path, 'runs list')
    from mage_ai.orchestration.db.models.schedules import (
        BlockRun,
        PipelineRun,
        PipelineSchedule,
    )

    query = PipelineRun.query
    if pipeline:
        query = query.filter(PipelineRun.pipeline_uuid == pipeline)
    if trigger is not None:
        query = query.filter(PipelineRun.pipeline_schedule_id == trigger)
    rows = []
    schedules = {}
    for run in query.order_by(PipelineRun.id.desc()).yield_per(200):
        if status and _value(run.status) != status:
            continue
        schedule_id = run.pipeline_schedule_id
        if schedule_id is not None and schedule_id not in schedules:
            schedules[schedule_id] = PipelineSchedule.query.filter(
                PipelineSchedule.id == schedule_id).first()
        schedule = schedules.get(schedule_id)
        if not _in_project(project_path, run, schedule):
            continue
        block_runs = BlockRun.query.filter(BlockRun.pipeline_run_id == run.id).all()
        rows.append(describe_run(run, schedule, block_runs))
        if len(rows) >= limit:
            break
    if as_json:
        typer.echo(json.dumps(dict(runs=rows), indent=2, ensure_ascii=False))
    else:
        typer.echo(runs_table(rows, filtered=bool(pipeline or status or trigger is not None)),
                   nl=False)


def _run(project_path: str, run_id: int, command: str = 'runs show'):
    from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule

    run = PipelineRun.query.filter(PipelineRun.id == run_id).first()
    schedule = None
    if run is not None and run.pipeline_schedule_id is not None:
        schedule = PipelineSchedule.query.filter(
            PipelineSchedule.id == run.pipeline_schedule_id).first()
    if run is None or not _in_project(project_path, run, schedule):
        error(f'No run {run_id} in this project. mage runs list shows them.', command)
        raise typer.Exit(code=4)
    return run, schedule


def describe_block_runs(block_runs: List) -> List[Dict]:
    return [dict(
        id=b.id,
        block=b.block_uuid,
        status=_value(b.status),
        started_at=_iso(b.started_at),
        completed_at=_iso(b.completed_at),
        duration_seconds=None if _seconds(b.started_at, b.completed_at) is None
        else int(_seconds(b.started_at, b.completed_at)),
        attempt=b.attempt or 0,
        # What a failed block raised, kept for runs of mage run (I-1055).
        error=(b.metrics or {}).get('error') if isinstance(b.metrics, dict) else None,
        # The attempts it needed inside this run, by its retry_config (F-50).
        retries=(b.metrics or {}).get('retries') if isinstance(b.metrics, dict) else None,
        # Its code ran again after this earlier attempt had finished it (repeats.py).
        ran_again_after_attempt=(b.metrics or {}).get('ran_again_after_attempt')
        if isinstance(b.metrics, dict) else None,
    ) for b in sorted(block_runs, key=lambda b: b.id)]


def show_text(row: Dict, blocks: List[Dict]) -> str:
    from mage_ai.data_preparation.shared.retry import retries_text

    trigger = row['trigger']
    pairs = [
        ('Run', str(row['id'])),
        ('Pipeline', row['pipeline'] or ''),
        ('Trigger', f'{trigger["name"]} (id {trigger["id"]})' if trigger else 'none (mage run)'),
        ('Status', row['status']),
        ('Execution', row['execution_date'] or ''),
        ('Started', row['started_at'] or ''),
        ('Completed', row['completed_at'] or ''),
        ('Duration', duration(row['duration_seconds'])),
    ]
    out = ''.join(f'{key + ":":<11} {value}\n' for key, value in pairs)
    if not blocks:
        return out + '\nNo block runs.\n'
    headers = ['BLOCK', 'STATUS', 'STARTED', 'DURATION', 'ATTEMPT']
    lines = [[b['block'] or '', b['status'],
              (b['started_at'] or '').replace('T', ' ').replace('Z', ''),
              duration(b['duration_seconds']), str(b['attempt'])] for b in blocks]
    widths = [max(len(h), *(len(line[i]) for line in lines)) for i, h in enumerate(headers)]
    table = ['  '.join(h.ljust(w) for h, w in zip(headers, widths)).rstrip()]
    table += ['  '.join(c.ljust(w) for c, w in zip(line, widths)).rstrip() for line in lines]
    out += '\n' + '\n'.join(table) + '\n'
    for b in blocks:
        if b.get('retries'):
            out += f'\n{retries_text(b["block"], b["retries"])}\n'
        if b.get('ran_again_after_attempt') is not None:
            out += (f'\n{b["block"]} ran again after attempt {b["ran_again_after_attempt"]} '
                    'had finished its code: what it writes or sends outside MageML may be '
                    'repeated.\n')
        if b.get('error'):
            indented = ''.join(f'  {line}\n' for line in b['error'].splitlines())
            out += f'\nError of {b["block"]}:\n{indented}'
    return out


@runs_app.command('show')
def show_run(project_path: str = PROJECT, run_id: int = RUN, as_json: bool = JSON_OUTPUT):
    """Show a run: its trigger, status, times, each block run with its duration, and the
    error each failed block of a mage run raised."""
    project_path = _setup(project_path, 'runs show')
    from mage_ai.orchestration.db.models.schedules import BlockRun

    run, schedule = _run(project_path, run_id, 'runs show')
    block_runs = BlockRun.query.filter(BlockRun.pipeline_run_id == run.id).all()
    row = describe_run(run, schedule, block_runs)
    blocks = describe_block_runs(block_runs)
    if as_json:
        typer.echo(json.dumps(dict(row, block_runs=blocks), indent=2, ensure_ascii=False))
    else:
        typer.echo(show_text(row, blocks), nl=False)


@runs_app.command('cancel')
def cancel_run(project_path: str = PROJECT, run_id: int = RUN):
    """Cancel a run that has not finished, as the UI's Cancel does: its jobs stop."""
    project_path = _setup(project_path, 'runs cancel')
    from mage_ai.api.resources.PipelineRunResource import PipelineRunResource

    run, _ = _run(project_path, run_id, 'runs cancel')
    status = _value(run.status)
    if status in FINISHED:
        typer.echo(f'Run {run_id} is {status}; nothing to cancel.')
        return
    PipelineRunResource(run, None).update(dict(status='cancelled'))
    typer.echo(f'Run {run_id} cancelled (it was {status}).')


@runs_app.command('retry')
def retry_run(
    project_path: str = PROJECT,
    run_id: int = RUN,
    from_block: Optional[str] = typer.Option(None, '--from-block', help='run this block and '
                                             'every block after it again; by default the '
                                             'blocks that did not complete.'),
):
    """
    Run a run's blocks again, as the UI's Retry does: those that did not complete, or a block
    and those after it with --from-block. The server's scheduler runs them.
    """
    project_path = _setup(project_path, 'runs retry')
    from mage_ai.api.resources.PipelineRunResource import PipelineRunResource
    from mage_ai.data_preparation.models.pipeline import Pipeline

    run, _ = _run(project_path, run_id, 'runs retry')
    if _value(run.status) == 'completed' and not from_block:
        # The API's retry of a completed run marks it running with no block to run.
        error(f'Run {run_id} completed: nothing to retry. --from-block runs a block and '
              'those after it again.', 'runs retry')
        raise typer.Exit(code=1)
    if from_block:
        pipeline = Pipeline.get(run.pipeline_uuid, repo_path=project_path)
        if pipeline is None or pipeline.get_block(from_block) is None:
            error(f'No block {_e(from_block)} in pipeline {run.pipeline_uuid}.', 'runs retry')
            raise typer.Exit(code=4)
    payload = dict(pipeline_run_action='retry_blocks')
    if from_block:
        payload['from_block_uuid'] = from_block
    PipelineRunResource(run, None).update(payload)
    typer.echo(f'Run {run_id} retried' + (f' from {from_block}' if from_block else '')
               + "; the server's scheduler runs it.")


def wait_summary(row: Dict):
    """The line `mage runs wait` ends with and its exit code; the Rust CLI's are the same."""
    blocks = row['blocks']
    total = sum(blocks.values())
    done = blocks.get('completed', 0)
    took = duration(row['duration_seconds'])
    took = f' in {took}' if took else ''
    if row['status'] == 'completed':
        return f'Run {row["id"]} completed{took} ({done}/{total} blocks).', 0
    if row['status'] == 'failed':
        return (f'Run {row["id"]} failed{took} ({done}/{total} blocks completed, '
                f'{blocks.get("failed", 0)} failed).'), 1
    return f'Run {row["id"]} was {row["status"]}.', 1


@runs_app.command('wait')
def wait_run(
    project_path: str = PROJECT,
    run_id: int = RUN,
    timeout: Optional[int] = typer.Option(None, '--timeout', help='give up after this many '
                                          'seconds, with exit code 124.'),
):
    """
    Wait for a run to end, with its blocks' progress, and exit 0 when it completed, 1 when it
    failed or was cancelled: for scripts and CI after mage triggers run.
    """
    project_path = _setup(project_path, 'runs wait')
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import BlockRun

    started = time.monotonic()
    last = None
    while True:
        db_connection.session.expire_all()
        run, schedule = _run(project_path, run_id, 'runs wait')
        block_runs = BlockRun.query.filter(BlockRun.pipeline_run_id == run.id).all()
        row = describe_run(run, schedule, block_runs)
        finished = sum(count for status, count in row['blocks'].items()
                       if status in ('completed', 'failed', 'cancelled', 'upstream_failed',
                                     'condition_failed'))
        line = f'run {run.id}: {finished}/{sum(row["blocks"].values())} blocks, {row["status"]}'
        if line != last:
            typer.echo(line, err=True)
            last = line
        if row['status'] in FINISHED:
            summary, code = wait_summary(row)
            typer.echo(summary)
            raise typer.Exit(code=code)
        if timeout is not None and time.monotonic() - started >= timeout:
            error(f'Run {run.id} is still {row["status"]} after {timeout} s (--timeout).',
                  'runs wait')
            raise typer.Exit(code=124)
        time.sleep(1)


# ------------------------------------------------------------------------------ logs

def log_folder(project_path: str, run) -> Optional[str]:
    """The run's local log folder; None when the project keeps logs in S3 or GCS."""
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.settings.repo import get_variables_dir

    pipeline = Pipeline.get(run.pipeline_uuid, repo_path=project_path, check_if_exists=True)
    config = getattr(getattr(pipeline, 'repo_config', None), 'logging_config', None) or {}
    if config.get('type') in ('s3', 'gcs'):
        return None
    logs_dir = os.getenv('LOGS_DIR_PATH') or get_variables_dir(repo_path=project_path)
    return os.path.join(logs_dir, 'pipelines', run.pipeline_uuid, '.logs',
                        run.execution_partition or '')


def _segments(folder: str) -> List[str]:
    """Each log of the folder with its rotated segments, oldest first, logs by name."""
    files = []
    for path in sorted(glob.glob(os.path.join(glob.escape(folder), '*.log'))):
        numbered = []
        for candidate in glob.glob(f'{glob.escape(path)}.*'):
            suffix = candidate[len(path) + 1:]
            if re.fullmatch(r'[0-9]+', suffix):
                numbered.append((int(suffix), candidate))
        files.append([c for _, c in sorted(numbered, reverse=True)] + [path])
    return files


def parse_line(line: str, block_from_file: str) -> Dict:
    """A log line: `<local time> <JSON>` as MageML writes it, or plain text."""
    prefix, _, rest = line.partition(' ')
    try:
        data = json.loads(rest)
        if not isinstance(data, dict):
            raise ValueError
    except ValueError:
        return dict(time=None, level='', block=block_from_file, message=line)
    stamp = data.get('timestamp')
    when = None
    if isinstance(stamp, (int, float)) and not isinstance(stamp, bool) and math.isfinite(stamp):
        when = datetime.fromtimestamp(stamp, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    message = data.get('message')
    if message is None:
        message = ''
    elif not isinstance(message, str):
        # Compact with sorted keys: the Rust CLI writes the same.
        message = json.dumps(message, ensure_ascii=False, separators=(',', ':'),
                             sort_keys=True)
    block = data.get('block_uuid')
    return dict(time=when, level=str(data.get('level') or '').upper(),
                block=block if isinstance(block, str) and block else block_from_file,
                message=message,
                timestamp=stamp if isinstance(stamp, (int, float))
                and not isinstance(stamp, bool) and math.isfinite(stamp) else None)


def read_logs(folder: str) -> List[Dict]:
    """Every line of the run's logs, in time order (lines without a time keep their place
    after the line before them)."""
    entries = []
    for file_index, segments in enumerate(_segments(folder)):
        # A block's file is its name; scheduler.log and pipeline.log are named so.
        name = os.path.basename(segments[-1])[:-len('.log')]
        block = name
        last = 0.0
        position = 0
        for segment in segments:
            with open(segment, encoding='utf-8', errors='replace') as file:
                for raw in file:
                    line = raw.rstrip('\n')
                    if not line.strip():
                        continue
                    entry = parse_line(line, block)
                    if entry.get('timestamp') is not None:
                        last = entry['timestamp']
                    entry['key'] = (name, position)
                    entries.append((last, file_index, position, entry))
                    position += 1
    entries.sort(key=lambda item: item[:3])
    return [entry for *_, entry in entries]


def _rank(level: str) -> Optional[int]:
    """A line's level among LEVELS; logger.exception writes EXCEPTION, an error (I-1059)."""
    level = level.lower()
    level = 'error' if level == 'exception' else level
    return LEVELS.index(level) if level in LEVELS else None


def _at_level(entries: List[Dict], floor: int) -> List[Dict]:
    """Lines at the level or above, each with the plain lines that follow it in its file
    (a traceback written under its message)."""
    kept, last = [], {}
    for entry in entries:
        name, position = entry['key']
        rank = _rank(entry['level'])
        if (rank is not None and rank >= floor) or (
                not entry['level'] and last.get(name) == position - 1):
            kept.append(entry)
            last[name] = position
    return kept


def filter_logs(entries: List[Dict], block: Optional[str], level: Optional[str],
                grep: Optional[str], tail: Optional[int]) -> List[Dict]:
    if block:
        entries = [e for e in entries if e['block'] == block]
    if level:
        entries = _at_level(entries, LEVELS.index(level))
    if grep:
        needle = grep.lower()
        entries = [e for e in entries if needle in e['message'].lower()]
    if tail is not None:
        entries = entries[-tail:] if tail > 0 else []
    return entries


def no_lines(run_id: int, metrics) -> str:
    """What a run without log lines says; the Rust CLI says the same."""
    if isinstance(metrics, dict) and 'command_line' in metrics:
        return (f'Run {run_id} has no log lines: it ran with mage run, which prints to the '
                'terminal.')
    return f'Run {run_id} has no log lines yet.'


def log_text(entry: Dict) -> str:
    return (f'{entry["time"] or "-":<19} {entry["level"] or "-":<8} {entry["block"] or "-"}: '
            f'{entry["message"]}')


def _public(entry: Dict) -> Dict:
    return dict(time=entry['time'], level=entry['level'], block=entry['block'],
                message=entry['message'])


@app.command('logs')
def logs(
    project_path: str = PROJECT,
    run_id: int = RUN,
    block: Optional[str] = typer.Option(None, '--block', help="only this block's lines."),
    level: Optional[str] = typer.Option(None, '--level', help='only lines at this level or '
                                        'above: debug, info, warning, error or critical.'),
    grep: Optional[str] = typer.Option(None, '--grep', help='only lines whose message has this '
                                       'text (any case).'),
    tail: Optional[int] = typer.Option(None, '--tail', help='only the last this many lines.'),
    follow: bool = typer.Option(False, '--follow', '-f', help='keep printing new lines until '
                                'the run finishes.'),
    as_json: bool = typer.Option(False, '--json', help='print JSON lines (time, level, block, '
                                 'message) instead of text.'),
):
    """
    Print a run's logs, its blocks' and the scheduler's, in time order, every line in full;
    with filters by block, level and text, and -f to follow a run that is going on.
    """
    _check_choice(level, LEVELS, '--level', 'logs')
    project_path = _setup(project_path, 'logs')
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    run, _ = _run(project_path, run_id, 'logs')
    folder = log_folder(project_path, run)
    if folder is None:
        error('This project keeps its logs in S3 or GCS (logging_config in metadata.yaml): '
              "read them on the run's page.", 'logs')
        raise typer.Exit(code=1)

    def emit(entries: List[Dict]) -> None:
        for entry in entries:
            typer.echo(json.dumps(_public(entry), ensure_ascii=False, separators=(',', ':'))
                       if as_json
                       else log_text(entry))

    from mage_ai.orchestration.db import db_connection

    entries = read_logs(folder) if os.path.isdir(folder) else []
    emit(filter_logs(entries, block, level, grep, tail))
    if not entries and not follow:
        typer.echo(no_lines(run.id, run.metrics), err=True)
    if not follow:
        return
    seen = {entry['key'] for entry in entries}
    while True:
        # The status before reading: lines written up to the end are printed.
        db_connection.session.expire_all()
        status = _value(PipelineRun.query.filter(PipelineRun.id == run.id).first().status)
        time.sleep(1)
        entries = read_logs(folder) if os.path.isdir(folder) else []
        new = [entry for entry in entries if entry['key'] not in seen]
        seen.update(entry['key'] for entry in new)
        emit(filter_logs(new, block, level, grep, None))
        if status in FINISHED:
            return


@app.command('health')
def health(
    project_path: str = PROJECT,
    pipeline: str = typer.Argument(..., help='the pipeline.'),
    once: bool = typer.Option(False, '--once', help='print the dashboard as text, once.'),
    as_json: bool = typer.Option(False, '--json', help='print it as JSON (documented keys).'),
    light: bool = typer.Option(False, '--light', help='colors for a light terminal.'),
):
    """
    Show how a pipeline is doing: its runs over 30 days (a strip of statuses, success rates,
    p50 and p95 durations), the blocks that failed with their last error, and its triggers;
    a dashboard that refreshes itself. Exits with 3 when the pipeline is failing or degraded
    (--once, --json), for cron and CI.
    """
    error('mage health is part of the Rust CLI (mageml-cli, installed with MageML); it is not '
          'installed in this environment, or MAGE_CLI=python is set.', 'health')
    raise typer.Exit(code=1)
