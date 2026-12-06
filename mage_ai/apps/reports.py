"""
Scheduled reports (DATA_APPS.md, slice 1): a notebook or a Quarto document in
reports/<name>/, rendered to HTML on a schedule, after a pipeline completes a run, or on
request, kept with its history, served to signed-in users with its role, and emailed to its
recipients as a link.

    reports/daily_sales/report.yaml:
      kind: notebook            # python (report.py, "# %%" cells) or quarto (report.qmd)
      source: report.ipynb      # the default for the kind
      title: Daily sales
      schedule: "0 7 * * *"     # optional cron, UTC
      after: [sales_daily]      # optional: after a completed run of one of these pipelines
      recipients: [ana@example.com]
      role: viewer              # viewer (default), editor or admin

A render runs the source in its own process with MAGE_REPO_PATH set (so
`mage_ai.apps.dataset(...)` reads the project's datasets), within TIMEOUT_SECONDS, and keeps
.mage/reports/<name>/<render id>/report.html with render.json; the last RENDERS_KEPT renders.
"""
import fcntl
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import yaml

REPORTS_FOLDER = 'reports'
RENDERS_DIR = Path('.mage') / 'reports'
KINDS = {'notebook': '.ipynb', 'python': '.py', 'quarto': '.qmd'}
CELL = re.compile(r'^# %%(.*)$')
ROLES = ('viewer', 'editor', 'admin')
NAME = re.compile(r'^[a-z][a-z0-9_]{0,63}$')
RENDERS_KEPT = 30
TIMEOUT_SECONDS = 15 * 60
# After TIMEOUT_SECONDS a cell stops; past this more the render's processes are killed.
TIMEOUT_GRACE_SECONDS = 60
SCHEDULE_FILE = 'schedule.json'
ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')


class ReportError(Exception):
    pass


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(when: datetime) -> str:
    return when.isoformat(timespec='seconds')


def load(repo_path: str, name: str) -> Dict:
    if not NAME.match(name or ''):
        raise ReportError(f'{name!r} is not a report name (lower case, digits and _).')
    folder = Path(repo_path) / REPORTS_FOLDER / name
    settings_file = folder / 'report.yaml'
    if not settings_file.is_file():
        raise ReportError(f'No report {name}: {REPORTS_FOLDER}/{name}/report.yaml is missing.')
    try:
        settings = yaml.safe_load(settings_file.read_text(encoding='utf-8')) or {}
    except yaml.YAMLError as error:
        raise ReportError(f'{REPORTS_FOLDER}/{name}/report.yaml is not YAML: {error}')
    if not isinstance(settings, dict):
        raise ReportError(f'{REPORTS_FOLDER}/{name}/report.yaml is a mapping of settings.')
    kind = settings.get('kind', 'notebook')
    if kind not in KINDS:
        raise ReportError(f'Report {name}: kind is notebook, python or quarto, not {kind!r}.')
    source = settings.get('source') or f'report{KINDS[kind]}'
    if '/' in source or '\\' in source or not (folder / source).is_file():
        raise ReportError(f'Report {name}: the source {source} is not in its folder.')
    role = settings.get('role', 'viewer')
    if role not in ROLES:
        raise ReportError(f'Report {name}: role is one of {", ".join(ROLES)}.')
    schedule = settings.get('schedule')
    if schedule:
        from mage_ai.shared.croniter import croniter

        if not croniter.is_valid(str(schedule)):
            raise ReportError(f'Report {name}: schedule {schedule!r} is not a cron expression.')
    after = settings.get('after') or []
    recipients = settings.get('recipients') or []
    if not isinstance(after, list) or not isinstance(recipients, list):
        raise ReportError(f'Report {name}: after and recipients are lists.')
    return dict(
        name=name, kind=kind, source=source, title=str(settings.get('title') or name),
        schedule=str(schedule) if schedule else None, after=[str(p) for p in after],
        recipients=[str(r) for r in recipients], role=role,
    )


def listed(repo_path: str) -> List[Dict]:
    """Each report with its latest render; a report whose settings are wrong says why."""
    folder = Path(repo_path) / REPORTS_FOLDER
    found = []
    if not folder.is_dir():
        return found
    for entry in sorted(folder.iterdir()):
        if not (entry / 'report.yaml').is_file():
            continue
        try:
            report = load(repo_path, entry.name)
        except ReportError as error:
            report = dict(name=entry.name, error=str(error))
        renders_found = renders(repo_path, entry.name, limit=1) if NAME.match(entry.name) else []
        report['latest'] = renders_found[0] if renders_found else None
        found.append(report)
    return found


def _renders_folder(repo_path: str, name: str) -> Path:
    return Path(repo_path) / RENDERS_DIR / name


def renders(repo_path: str, name: str, limit: Optional[int] = None) -> List[Dict]:
    folder = _renders_folder(repo_path, name)
    if not folder.is_dir():
        return []
    found = []
    for entry in sorted(folder.iterdir(), reverse=True):
        meta = entry / 'render.json'
        if meta.is_file():
            try:
                record = json.loads(meta.read_text(encoding='utf-8'))
            except ValueError:
                continue
            # A render whose process stopped (the server or scheduler restarted) stays
            # "running" in its file: past the time limit it was interrupted.
            if record.get('status') == 'running' and (
                _now() - datetime.fromisoformat(record['started_at'])
            ).total_seconds() > TIMEOUT_SECONDS + 300:
                record.update(status='failed', error='Interrupted: the render stopped with '
                              'the process that ran it.')
            found.append(record)
        if limit and len(found) >= limit:
            break
    return found


def render_file(repo_path: str, name: str, render_id: str) -> Path:
    """The HTML of a render; `latest` is the newest that succeeded."""
    if render_id == 'latest':
        done = [r for r in renders(repo_path, name) if r.get('status') == 'succeeded']
        if not done:
            raise ReportError(f'Report {name} has no successful render yet.')
        render_id = done[0]['id']
    if not re.match(r'^[0-9TZ\-a-f]+$', render_id or ''):
        raise ReportError(f'No render {render_id} of report {name}.')
    path = _renders_folder(repo_path, name) / render_id / 'report.html'
    if not path.is_file():
        raise ReportError(f'No render {render_id} of report {name}.')
    return path


def notebook_of_script(text: str, title: Optional[str] = None) -> str:
    """A Python file in percent format (cells start at "# %%", "# %% [markdown]" for text
    whose lines are comments) as a notebook."""
    import nbformat

    cells, kind, lines = [], 'code', []

    def close():
        body = '\n'.join(lines).strip('\n')
        if kind == 'markdown':
            body = '\n'.join(re.sub(r'^# ?', '', line) for line in body.splitlines())
            if body.strip():
                cells.append(nbformat.v4.new_markdown_cell(body))
        elif body.strip():
            cells.append(nbformat.v4.new_code_cell(body))

    for line in text.splitlines():
        found = CELL.match(line)
        if found:
            close()
            kind, lines = ('markdown' if '[markdown]' in found[1] else 'code'), []
        else:
            lines.append(line)
    close()
    book = nbformat.v4.new_notebook(cells=cells)
    book.metadata['kernelspec'] = dict(name='python3', display_name='Python 3',
                                       language='python')
    if title:
        book.metadata['title'] = title
    return nbformat.writes(book)


def _command(report: Dict, source: Path, output: Path) -> List[str]:
    if report['kind'] == 'python':
        notebook = source.with_suffix('.mage-report.ipynb')
        notebook.write_text(notebook_of_script(source.read_text(encoding='utf-8'),
                                               report['title']), encoding='utf-8')
        source = notebook
    if report['kind'] in ('notebook', 'python'):
        return [sys.executable, '-m', 'nbconvert', '--to', 'html', '--execute',
                f'--ExecutePreprocessor.timeout={TIMEOUT_SECONDS}', '--output-dir',
                str(output), '--output', 'report', str(source)]
    quarto = shutil.which('quarto')
    if quarto is None:
        raise ReportError('Quarto is not installed on this server: https://quarto.org/docs/'
                          'get-started/ (a .qmd report needs it).')
    return [quarto, 'render', str(source), '--to', 'html', '--output', 'report.html']


def _database_url() -> str:
    """The server's own database, with a relative SQLite path made absolute: the render
    runs in another folder, where a relative path names another file."""
    from mage_ai.orchestration.db import engine

    url = engine.url
    if url.drivername.startswith('sqlite') and url.database and url.database != ':memory:' \
            and not os.path.isabs(url.database):
        url = url.set(database=os.path.abspath(url.database))
    return url.render_as_string(hide_password=False)


def _environment(repo_path: str) -> Dict[str, str]:
    from mage_ai.orchestration.constants import DATABASE_CONNECTION_URL_ENV_VAR

    repo = os.path.abspath(repo_path)
    env = dict(os.environ, MAGE_REPO_PATH=repo, PYTHONPATH=os.pathsep.join(
        p for p in (repo, os.environ.get('PYTHONPATH')) if p))
    env[DATABASE_CONNECTION_URL_ENV_VAR] = _database_url()
    data_dir = _data_dir(repo)
    if data_dir:
        env['MAGE_DATA_DIR'] = data_dir
    # ENV=test_mage points a process at ./test.db whatever the URL says; the render reads
    # the database of the process that started it.
    if env.get('ENV') == 'test_mage':
        env.pop('ENV')
    return env


def _data_dir(repo: str) -> Optional[str]:
    """MAGE_DATA_DIR that gives the render this process's variables folder (settings/repo.py
    adds the project's name to an absolute MAGE_DATA_DIR other than the project), so block
    outputs are read where they were written, whatever decided the folder here."""
    from mage_ai.settings.repo import get_repo_name, get_variables_dir

    variables = get_variables_dir(repo_path=repo)
    if variables.startswith(('s3', 'gs')):
        return None
    variables = os.path.abspath(variables)
    if variables == repo:
        return repo
    name = get_repo_name(repo_path=repo)
    if os.path.basename(variables) == name:
        return os.path.dirname(variables)
    return None


def _run(command: List[str], cwd: Path, env: Dict[str, str]):
    """Runs a render in a process group of its own: on timeout the whole group is killed,
    the notebook's kernel and Quarto's pandoc and Jupyter with it, not only the command."""
    import signal

    process = subprocess.Popen(command, cwd=str(cwd), env=env, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, start_new_session=True)
    try:
        stdout, stderr = process.communicate(timeout=TIMEOUT_SECONDS + TIMEOUT_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.communicate()
        raise
    return process.returncode, stderr or stdout


def render(repo_path: str, name: str, trigger: str = 'on request') -> Dict:
    """Renders a report now; returns its render record (failed ones too)."""
    report = load(repo_path, name)
    started = _now()
    render_id = started.strftime('%Y%m%dT%H%M%SZ') + '-' + secrets.token_hex(2)
    output = _renders_folder(repo_path, name) / render_id
    output.mkdir(parents=True)
    # Real paths: Quarto writes through a path relative to the working folder, which a
    # symlink in the project's path (macOS /var is /private/var) breaks.
    output = output.resolve()
    record = dict(id=render_id, report=name, trigger=trigger, status='running',
                  started_at=_iso(started))
    (output / 'render.json').write_text(json.dumps(record), encoding='utf-8')
    work = output / 'work'
    error = None
    # Whatever fails, the render ends failed with why: a render left "running" showed so
    # for TIMEOUT_SECONDS before it read as interrupted.
    try:
        shutil.copytree(Path(repo_path) / REPORTS_FOLDER / name, work)
        command = _command(report, work / report['source'], output)
        code, text = _run(command, work, _environment(repo_path))
        produced = output / 'report.html'
        if report['kind'] == 'quarto' and (work / 'report.html').is_file():
            shutil.move(str(work / 'report.html'), produced)
        if code != 0 or not produced.is_file():
            # Tracebacks come colored for a terminal; the error is read on pages and in mail.
            error = ANSI.sub('', text or 'no output').strip()[-4000:]
    except ReportError as found:
        error = str(found)
    except subprocess.TimeoutExpired:
        error = f'The render took longer than {TIMEOUT_SECONDS // 60} minutes.'
    except Exception as found:
        error = f'{type(found).__name__}: {found}'
    shutil.rmtree(work, ignore_errors=True)
    finished = _now()
    record.update(status='failed' if error else 'succeeded', finished_at=_iso(finished),
                  seconds=round((finished - started).total_seconds(), 1))
    if error:
        record['error'] = error
    (output / 'render.json').write_text(json.dumps(record), encoding='utf-8')
    _prune(repo_path, name)
    if not error and report['recipients']:
        _email(repo_path, report, record)
    return record


def _prune(repo_path: str, name: str) -> None:
    folder = _renders_folder(repo_path, name)
    old = sorted((p for p in folder.iterdir() if p.is_dir()), reverse=True)[RENDERS_KEPT:]
    for entry in old:
        shutil.rmtree(entry, ignore_errors=True)


def link(report_name: str, render_id: str = 'latest') -> str:
    from mage_ai.settings.server import MAGE_PUBLIC_HOST

    host = (MAGE_PUBLIC_HOST or 'http://localhost:6789').rstrip('/')
    return f'{host}/reports/{report_name}/{render_id}'


def _email(repo_path: str, report: Dict, record: Dict) -> None:
    """The report's link to its recipients, through the project's email settings."""
    from dataclasses import replace

    from mage_ai.data_preparation.repo_manager import get_repo_config
    from mage_ai.orchestration.notification.config import NotificationConfig
    from mage_ai.services.email.email import send_email

    try:
        config = NotificationConfig.load(
            config=get_repo_config(repo_path).notification_config or {},
        )
        if config.email_config is None:
            raise ReportError('no email settings in the project\'s notification_config')
        send_email(
            replace(config.email_config, to_emails=report['recipients']),
            subject=f'Report: {report["title"]}',
            message=f'{report["title"]} was rendered {record["finished_at"]} '
                    f'({record["trigger"]}).\n\n{link(report["name"], record["id"])}\n',
            verbose=False,
        )
        record['email'] = f'sent to {len(report["recipients"])}'
    except Exception as error:
        record['email'] = f'not sent: {error}'
    folder = _renders_folder(repo_path, report['name']) / record['id']
    (folder / 'render.json').write_text(json.dumps(record), encoding='utf-8')


# ---------------------------------------------------------------- who reads them


def may_read(user, report: Dict) -> bool:
    """The report's role or a higher one, on the project (a project permission counts)."""
    from mage_ai.api.utils import (
        has_at_least_admin_role,
        has_at_least_editor_role,
        has_at_least_viewer_role,
    )
    from mage_ai.data_preparation.repo_manager import get_project_uuid
    from mage_ai.orchestration.constants import Entity

    check = dict(viewer=has_at_least_viewer_role, editor=has_at_least_editor_role,
                 admin=has_at_least_admin_role)[report.get('role') or 'viewer']
    return bool(check(user, Entity.PROJECT, get_project_uuid()))


def may_render(user, report: Dict) -> bool:
    """Rendering runs the report's code: an editor who may read it."""
    from mage_ai.api.utils import has_at_least_editor_role
    from mage_ai.data_preparation.repo_manager import get_project_uuid
    from mage_ai.orchestration.constants import Entity

    return may_read(user, report) and bool(
        has_at_least_editor_role(user, Entity.PROJECT, get_project_uuid()))


def is_rendering(repo_path: str, name: str) -> bool:
    with _running_lock:
        return (os.path.abspath(repo_path), name) in _running


# ---------------------------------------------------------------- what starts renders


def _schedule_state(repo_path: str) -> Path:
    return Path(repo_path) / RENDERS_DIR / SCHEDULE_FILE


def due(repo_path: str, now: Optional[datetime] = None) -> List[str]:
    """
    The scheduled reports due now, each once per cron tick: the last tick handled is kept,
    so a server that was down renders a missed tick once when it is back, not every missed
    one.
    """
    from mage_ai.shared.croniter import croniter

    now = now or _now()
    state_file = _schedule_state(repo_path)
    state_file.parent.mkdir(parents=True, exist_ok=True)
    with open(state_file.with_suffix('.lock'), 'a', encoding='utf-8') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            state = json.loads(state_file.read_text(encoding='utf-8')) \
                if state_file.is_file() else {}
        except ValueError:
            state = {}
        found = []
        for report in listed(repo_path):
            if report.get('error') or not report.get('schedule'):
                continue
            tick = croniter(report['schedule'], now).get_prev(datetime)
            last = state.get(report['name'])
            if last is None:
                # A new schedule starts at its next tick, not with a render now.
                state[report['name']] = _iso(tick)
                continue
            if datetime.fromisoformat(last) < tick:
                state[report['name']] = _iso(tick)
                found.append(report['name'])
        state_file.write_text(json.dumps(state), encoding='utf-8')
    return found


def after_pipeline(repo_path: str, pipeline_uuid: str) -> List[str]:
    """The reports waiting on a pipeline's completed runs."""
    return [r['name'] for r in listed(repo_path)
            if not r.get('error') and pipeline_uuid in (r.get('after') or [])]


_running: set = set()
_running_lock = threading.Lock()
# Renders at once in this process, across reports: twenty reports due at 07:00 started
# twenty notebook processes together.
MAX_PARALLEL = max(1, int(os.getenv('MAGE_REPORTS_MAX_PARALLEL') or 2))
_slots = threading.BoundedSemaphore(MAX_PARALLEL)


def render_in_background(repo_path: str, name: str, trigger: str) -> bool:
    """Renders on a thread of its own, one render of a report at a time; False when one
    is running already. The scheduler's tick does not wait for it."""
    key = (os.path.abspath(repo_path), name)
    with _running_lock:
        if key in _running:
            return False
        _running.add(key)

    def work():
        import logging

        try:
            with _slots:
                render(repo_path, name, trigger=trigger)
        except Exception as error:
            logging.getLogger(__name__).warning(f'Report {name} did not render: {error}')
        finally:
            with _running_lock:
                _running.discard(key)

    threading.Thread(target=work, daemon=True, name=f'report-{name}').start()
    return True


def check(repo_path: str) -> List[str]:
    """The scheduler's tick: starts the scheduled reports due now."""
    started = []
    for name in due(repo_path):
        if render_in_background(repo_path, name, 'schedule'):
            started.append(name)
    return started


def on_pipeline_completed(repo_path: str, pipeline_run) -> List[str]:
    """After a completed pipeline run: starts the reports that wait on its pipeline."""
    started = []
    uuid = pipeline_run.pipeline_uuid
    for name in after_pipeline(repo_path, uuid):
        if render_in_background(repo_path, name, f'after {uuid} run {pipeline_run.id}'):
            started.append(name)
    return started


def run_due(repo_path: str) -> List[Dict]:
    """The scheduler's tick: renders the scheduled reports due now."""
    done = []
    for name in due(repo_path):
        try:
            done.append(render(repo_path, name, trigger='schedule'))
        except ReportError as error:
            done.append(dict(report=name, status='failed', error=str(error)))
    return done


def run_after(repo_path: str, pipeline_uuid: str, pipeline_run_id: int) -> List[Dict]:
    done = []
    for name in after_pipeline(repo_path, pipeline_uuid):
        try:
            done.append(render(repo_path, name,
                               trigger=f'after {pipeline_uuid} run {pipeline_run_id}'))
        except ReportError as error:
            done.append(dict(report=name, status='failed', error=str(error)))
    return done


def wait_for_render(repo_path: str, name: str, timeout: float = 60.0) -> Optional[Dict]:
    """For tests and the CLI: the newest render once it is no longer running."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        found = renders(repo_path, name, limit=1)
        if found and found[0].get('status') != 'running':
            return found[0]
        time.sleep(0.5)
    return None
