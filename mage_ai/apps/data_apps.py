"""
Data apps (DATA_APPS.md, slice 2): a Streamlit, Dash or Shiny app in apps/<name>/, started
by the server on its first request, served at /apps/<name>/ to signed-in users with its
role (server/api/apps.py proxies HTTP and websockets to it), and stopped when idle.

    apps/sales_explorer/app.yaml:
      framework: streamlit      # dash or shiny
      source: app.py            # the default
      title: Sales explorer
      role: viewer              # viewer (default), editor or admin
      idle_minutes: 30          # stopped after this long without a request or a session
      datasets: [daily_sales]   # optional: restarted on a new page load once one of these
                                # has newer data (for apps that load data when they start)
      allow: [https://api.mapbox.com]  # optional: other origins its pages may connect to
                                       # and frame (apps/isolation.py)

An app runs in its own process group on a free port of 127.0.0.1, in the app's folder, with
the environment of mage_ai.apps.environment (dataset() works in it), and its output in
.mage/apps/<name>/app.log. At most MAX_RUNNING apps run at once: starting another stops the
least recently used one that has no open session.
"""
import asyncio
import importlib.util
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import yaml

from mage_ai.apps import gate
from mage_ai.apps.environment import child_environment
from mage_ai.apps.isolation import check_allow

APPS_FOLDER = 'apps'
STATE_DIR = Path('.mage') / 'apps'
NAME = re.compile(r'^[a-z][a-z0-9_]{0,63}$')
ROLES = ('viewer', 'editor', 'admin')
# The module each framework runs with, which is also the package to install.
FRAMEWORKS = {'streamlit': 'streamlit', 'dash': 'dash', 'shiny': 'shiny'}
# Shiny's pages use relative URLs and know no base path: its requests arrive without it.
STRIPS_PREFIX = ('shiny',)
START_TIMEOUT_SECONDS = 60
IDLE_MINUTES = 30
MAX_RUNNING = max(1, int(os.getenv('MAGE_APPS_MAX_RUNNING') or 4))
LOG_TAIL_BYTES = 20_000


class AppError(Exception):
    pass


class AppBusy(AppError):
    """MAX_RUNNING apps run, each with an open session."""


def load(repo_path: str, name: str) -> Dict:
    if not NAME.match(name or ''):
        raise AppError(f'{name!r} is not an app name (lower case, digits and _).')
    folder = Path(repo_path) / APPS_FOLDER / name
    settings_file = folder / 'app.yaml'
    if not settings_file.is_file():
        raise AppError(f'No app {name}: {APPS_FOLDER}/{name}/app.yaml is missing.')
    try:
        settings = yaml.safe_load(settings_file.read_text(encoding='utf-8')) or {}
    except yaml.YAMLError as error:
        raise AppError(f'{APPS_FOLDER}/{name}/app.yaml is not YAML: {error}')
    if not isinstance(settings, dict):
        raise AppError(f'{APPS_FOLDER}/{name}/app.yaml is a mapping of settings.')
    framework = settings.get('framework')
    if framework not in FRAMEWORKS:
        raise AppError(f'App {name}: framework is streamlit, dash or shiny, not {framework!r}.')
    source = str(settings.get('source') or 'app.py')
    if '/' in source or '\\' in source or not (folder / source).is_file():
        raise AppError(f'App {name}: the source {source} is not in its folder.')
    role = settings.get('role', 'viewer')
    if role not in ROLES:
        raise AppError(f'App {name}: role is one of {", ".join(ROLES)}.')
    idle = settings.get('idle_minutes', IDLE_MINUTES)
    if not isinstance(idle, (int, float)) or isinstance(idle, bool) or idle <= 0:
        raise AppError(f'App {name}: idle_minutes is a number of minutes above 0.')
    datasets = settings.get('datasets') or []
    if not isinstance(datasets, list):
        raise AppError(f'App {name}: datasets is a list of dataset ids.')
    try:
        allow = check_allow(settings.get('allow'))
    except ValueError as error:
        raise AppError(f'App {name}: {error}')
    return dict(
        name=name, framework=framework, source=source, title=str(settings.get('title') or name),
        role=role, idle_minutes=idle, datasets=[str(d) for d in datasets], allow=allow,
        installed=installed(framework),
    )


def listed(repo_path: str) -> List[Dict]:
    """Each app; an app whose settings are wrong says why."""
    folder = Path(repo_path) / APPS_FOLDER
    if not folder.is_dir():
        return []
    found = []
    for entry in sorted(folder.iterdir()):
        if not (entry / 'app.yaml').is_file():
            continue
        try:
            found.append(load(repo_path, entry.name))
        except AppError as error:
            found.append(dict(name=entry.name, error=str(error)))
    return found


def installed(framework: str) -> bool:
    return importlib.util.find_spec(FRAMEWORKS[framework]) is not None


def missing_message(framework: str) -> str:
    return (f'{framework} is not installed on this server: uv pip install "mage-ml[apps]" '
            f'(or uv pip install {FRAMEWORKS[framework]}).')


def public_base(name: str) -> str:
    """The app's path as the browser sees it, the server's base path included."""
    from mage_ai.settings import REQUESTS_BASE_PATH

    prefix = f'/{REQUESTS_BASE_PATH.strip("/")}' if REQUESTS_BASE_PATH else ''
    return f'{prefix}/apps/{name}'


def command(app: Dict, port: int, base: str) -> Tuple[List[str], Dict[str, str]]:
    """The command that runs the app on 127.0.0.1:port under base, and its own variables."""
    source = app['source']
    framework = app['framework']
    if framework == 'streamlit':
        return [
            sys.executable, '-m', 'mage_ai.apps.launch_streamlit', source,
            '--server.address', '127.0.0.1', '--server.port', str(port),
            '--server.baseUrlPath', base.strip('/'), '--server.headless', 'true',
            '--browser.gatherUsageStats', 'false', '--server.fileWatcherType', 'none',
            # No Deploy button or developer menu for readers.
            '--client.toolbarMode', 'viewer',
            # MageML's proxy checks who calls and from where: the session cookie
            # (SameSite=Strict) and the websocket's origin.
            '--server.enableCORS', 'false', '--server.enableXsrfProtection', 'false',
        ], {}
    if framework == 'dash':
        return ([sys.executable, '-m', 'mage_ai.apps.launch_dash', source, str(port)],
                dict(DASH_URL_BASE_PATHNAME=f'{base.rstrip("/")}/'))
    return [sys.executable, '-m', 'mage_ai.apps.launch_shiny', source, str(port)], {}


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def log_path(repo_path: str, name: str) -> Path:
    return Path(repo_path) / STATE_DIR / name / 'app.log'


def log_tail(repo_path: str, name: str, size: int = LOG_TAIL_BYTES) -> str:
    path = log_path(repo_path, name)
    if not path.is_file():
        return ''
    with open(path, 'rb') as file:
        file.seek(max(0, path.stat().st_size - size))
        return file.read().decode('utf-8', errors='replace')


def data_marker(app: Dict, repo_path: str) -> Optional[Tuple]:
    """The latest completed block run of each of the app's datasets: a new one is newer
    data."""
    if not app.get('datasets'):
        return None
    from mage_ai.data_preparation import datasets

    try:
        entries = {e['id']: e for e in datasets.load(repo_path)}
        marker = []
        for dataset_id in app['datasets']:
            entry = entries.get(dataset_id)
            run = next((r for r in datasets._latest_runs(entry['pipeline'], entry['block'], 20)
                        if datasets._status(r) == 'completed'), None) if entry else None
            marker.append(run.id if run else None)
        return tuple(marker)
    except Exception:
        return None


@dataclass
class RunningApp:
    key: Tuple[str, str]
    app: Dict
    process: subprocess.Popen
    port: int
    started_at: float
    last_used: float
    marker: Optional[Tuple] = None
    sessions: int = 0
    # Sent by MageML's proxy on every request; the app refuses requests without it
    # (apps/gate.py).
    secret: str = field(default='', repr=False)
    log: object = field(default=None, repr=False)

    @property
    def alive(self) -> bool:
        return self.process.poll() is None

    def status(self) -> Dict:
        return dict(state='running' if self.alive else 'stopped', port=self.port,
                    started_at=self.started_at, last_used=self.last_used,
                    sessions=self.sessions)


class AppManager:
    """The apps this server runs. Used from the server's event loop."""

    def __init__(self):
        self.running: Dict[Tuple[str, str], RunningApp] = {}
        self._starting: Dict[Tuple[str, str], asyncio.Lock] = {}

    @staticmethod
    def key(repo_path: str, name: str) -> Tuple[str, str]:
        return os.path.abspath(repo_path), name

    def get(self, repo_path: str, name: str) -> Optional[RunningApp]:
        found = self.running.get(self.key(repo_path, name))
        if found is not None and not found.alive:
            self._forget(found)
            return None
        return found

    def status(self, repo_path: str, name: str) -> Dict:
        found = self.get(repo_path, name)
        return found.status() if found else dict(state='stopped', sessions=0)

    async def ensure(self, repo_path: str, app: Dict, fresh_page: bool = False) -> RunningApp:
        """The app running, started when it is not; on a fresh page load an app whose
        datasets have newer data and no open session starts again."""
        key = self.key(repo_path, app['name'])
        lock = self._starting.setdefault(key, asyncio.Lock())
        async with lock:
            found = self.get(repo_path, app['name'])
            if found is not None and fresh_page and found.sessions == 0 and app.get('datasets'):
                marker = await asyncio.to_thread(data_marker, app, repo_path)
                if marker is not None and marker != found.marker:
                    self.stop(repo_path, app['name'])
                    found = None
            if found is None:
                found = await self._start(repo_path, app)
            found.last_used = time.time()
            return found

    async def _start(self, repo_path: str, app: Dict) -> RunningApp:
        if not installed(app['framework']):
            raise AppError(missing_message(app['framework']))
        self._make_room()
        port = free_port()
        args, extra = command(app, port, public_base(app['name']))
        secret = secrets.token_urlsafe(32)
        env = dict(child_environment(repo_path), **extra, **{gate.ENV: secret})
        path = log_path(repo_path, app['name'])
        path.parent.mkdir(parents=True, exist_ok=True)
        marker = await asyncio.to_thread(data_marker, app, repo_path)
        log = open(path, 'wb')
        try:
            process = subprocess.Popen(
                args, cwd=str(Path(repo_path) / APPS_FOLDER / app['name']), env=env,
                stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                start_new_session=True,
            )
        except BaseException:
            log.close()
            raise
        _pid_file(repo_path, app['name']).write_text(str(process.pid), encoding='utf-8')
        now = time.time()
        found = RunningApp(key=self.key(repo_path, app['name']), app=app, process=process,
                           port=port, started_at=now, last_used=now, marker=marker, log=log,
                           secret=secret)
        self.running[found.key] = found
        deadline = time.monotonic() + START_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            if not found.alive:
                self._forget(found)
                raise AppError(f'App {app["name"]} stopped as it started:\n'
                               f'{log_tail(repo_path, app["name"], 4000)}')
            if await asyncio.to_thread(_accepts, port):
                return found
            await asyncio.sleep(0.2)
        self.stop(repo_path, app['name'])
        raise AppError(f'App {app["name"]} did not answer within {START_TIMEOUT_SECONDS} s:\n'
                       f'{log_tail(repo_path, app["name"], 4000)}')

    def _make_room(self) -> None:
        alive = [a for a in list(self.running.values()) if a.alive]
        if len(alive) < MAX_RUNNING:
            return
        idle = sorted((a for a in alive if a.sessions == 0), key=lambda a: a.last_used)
        if not idle:
            raise AppBusy(f'{MAX_RUNNING} apps are running, each with someone using it '
                          '(MAGE_APPS_MAX_RUNNING).')
        self._stop(idle[0])

    def stop(self, repo_path: str, name: str) -> bool:
        found = self.running.get(self.key(repo_path, name))
        if found is None:
            return False
        self._stop(found)
        return True

    def _stop(self, found: RunningApp, wait: bool = False) -> None:
        """SIGTERM to the app's process group, SIGKILL if it is still there 5 s later. The
        server's event loop does not wait for it (it waited up to 5 s, every request with
        it): a thread does, unless wait (the server's exit)."""
        process = found.process
        self._forget(found)
        if process.poll() is not None:
            return

        def finish():
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()

        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            process.wait()
            return
        if wait:
            finish()
        else:
            threading.Thread(target=finish, daemon=True, name='stop-app').start()

    def _forget(self, found: RunningApp) -> None:
        if found.log is not None:
            found.log.close()
        _pid_file(*found.key).unlink(missing_ok=True)
        self.running.pop(found.key, None)

    def stop_idle(self, now: Optional[float] = None) -> List[str]:
        now = now or time.time()
        stopped = []
        for found in list(self.running.values()):
            if not found.alive:
                self._forget(found)
            elif found.sessions == 0 and \
                    now - found.last_used > float(found.app['idle_minutes']) * 60:
                self._stop(found)
                stopped.append(found.app['name'])
        return stopped

    def stop_all(self) -> None:
        for found in list(self.running.values()):
            self._stop(found, wait=True)


def _pid_file(repo_path: str, name: str) -> Path:
    return Path(repo_path) / STATE_DIR / name / 'app.pid'


def stop_leftovers(repo_path: str) -> List[str]:
    """At server start: the apps a server that ended without stopping them (killed, or
    crashed) left running, each in the process group it was started in. A pid is only
    taken for the app's while that process still runs in the app's folder."""
    import psutil

    stopped = []
    folder = Path(repo_path) / STATE_DIR
    if not folder.is_dir():
        return stopped
    for pid_file in folder.glob('*/app.pid'):
        name = pid_file.parent.name
        try:
            pid = int(pid_file.read_text(encoding='utf-8').strip())
            process = psutil.Process(pid)
            same = Path(process.cwd()).resolve() == \
                (Path(repo_path) / APPS_FOLDER / name).resolve()
        except (ValueError, OSError, psutil.Error):
            same = False
        if same:
            try:
                os.killpg(pid, signal.SIGKILL)
                stopped.append(name)
            except (ProcessLookupError, PermissionError):
                pass
        pid_file.unlink(missing_ok=True)
    return stopped


def _accepts(port: int) -> bool:
    try:
        with socket.create_connection(('127.0.0.1', port), timeout=0.5):
            return True
    except OSError:
        return False


manager = AppManager()
