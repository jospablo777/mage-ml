"""
The project's LLM gateway (`mage-service llm`) beside MageML: started when the project has
llm.yaml, with a token of its own, restarted when it stops, restarted with the new settings
when llm.yaml changes (the running one stays when the new settings are wrong), and its
address and token in MAGE_LLM_URL and MAGE_LLM_TOKEN for the block runs this process
starts. `mage_ai.llm` starts it on the first call when no one did.
"""
import json
import logging
import os
import secrets
import socket
import subprocess
import threading
import time
from pathlib import Path
from typing import Dict, Optional

import yaml

SETTINGS_FILE = 'llm.yaml'
READY_SECONDS = 15
# How often the watcher looks at the process and at llm.yaml.
WATCH_SECONDS = 2.0
# Waits before a restart: doubled after each quick failure, back to the first once the
# gateway ran this long.
RESTART_WAITS = (1.0, 30.0)
STEADY_SECONDS = 60.0

logger = logging.getLogger(__name__)


class GatewayNotStarted(Exception):
    pass


def settings_path(repo_path: Optional[str] = None) -> Optional[Path]:
    """The project's llm.yaml, None without one."""
    if repo_path is None:
        from mage_ai.settings.repo import get_repo_path

        repo_path = get_repo_path()
    path = Path(repo_path) / SETTINGS_FILE
    return path if path.is_file() else None


def load_settings(path: Path) -> Dict:
    """llm.yaml with its templates rendered ({{ env_var('NAME') }}), as the gateway reads it."""
    from jinja2 import Template

    from mage_ai.data_preparation.shared.utils import get_template_vars

    text = Template(path.read_text(encoding='utf-8')).render(**get_template_vars())
    settings = yaml.safe_load(text)
    if not isinstance(settings, dict):
        raise GatewayNotStarted(f'{path} is not a mapping of routes, limits, cache and redact.')
    return settings


def store_dir(repo_path: Optional[str] = None) -> Path:
    """Where the gateway keeps usage and its cache (llm.db): the project's data folder."""
    from mage_ai.settings.repo import get_variables_dir

    return Path(get_variables_dir(repo_path=repo_path)) / 'llm'


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def _engine_with_llm() -> Path:
    """The first engine that has the `llm` command: an older install lacks it."""
    from mage_ai.pipeline_services.engine import engine_paths

    tried = []
    for engine in engine_paths():
        try:
            answered = subprocess.run([str(engine), 'llm', '--help'], capture_output=True,
                                      timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            answered = None
        if answered is not None and answered.returncode == 0:
            return engine
        tried.append(str(engine))
    raise GatewayNotStarted(
        f'No service engine has the llm command ({", ".join(tried)}); upgrade mage-ml[services].'
    )


class Gateway:
    """One gateway process for one project, kept running by a watcher thread."""

    def __init__(self, repo_path: str):
        self.repo_path = repo_path
        self.token = secrets.token_urlsafe(32)
        # MAGE_LLM_PORT fixes the port, for a Prometheus scraper on this machine.
        self.port = int(os.getenv('MAGE_LLM_PORT') or 0) or _free_port()
        self.store = store_dir(repo_path)
        self.process: Optional[subprocess.Popen] = None
        self.engine: Optional[Path] = None
        self.settings_mtime: Optional[float] = None
        self.stopping = threading.Event()
        self.lock = threading.Lock()

    @property
    def url(self) -> str:
        return f'http://127.0.0.1:{self.port}'

    def _write_settings(self) -> Path:
        path = settings_path(self.repo_path)
        if path is None:
            raise GatewayNotStarted(f'{self.repo_path} has no {SETTINGS_FILE}.')
        self.settings_mtime = path.stat().st_mtime
        settings = load_settings(path)
        self.store.mkdir(parents=True, exist_ok=True)
        written = self.store / 'settings.json'
        partial = written.with_suffix('.json.partial')
        # The rendered settings may hold values from the environment: only this user reads
        # them.
        descriptor = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as f:
            json.dump(settings, f)
        os.replace(partial, written)
        return written

    def _launch(self, settings: Path) -> subprocess.Popen:
        if self.engine is None:
            self.engine = _engine_with_llm()
        process = subprocess.Popen(
            [str(self.engine), 'llm', '--config', str(settings), '--store', str(self.store),
             '--listen', f'127.0.0.1:{self.port}', '--exit-with-parent'],
            env={**os.environ, 'MAGE_LLM_TOKEN': self.token},
        )
        deadline = time.monotonic() + READY_SECONDS
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise GatewayNotStarted(
                    f'The LLM gateway exited with code {process.returncode} before it listened '
                    'on its port; its log is above.'
                )
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=0.5):
                    return process
            except OSError:
                time.sleep(0.1)
        _stop(process)
        raise GatewayNotStarted(f'The LLM gateway did not listen within {READY_SECONDS} s.')

    def start(self) -> None:
        with self.lock:
            self.process = self._launch(self._write_settings())
        threading.Thread(target=self._watch, daemon=True, name='llm-gateway').start()

    def _settings_changed(self) -> bool:
        path = settings_path(self.repo_path)
        return path is not None and path.stat().st_mtime != self.settings_mtime

    def _restart(self, reason: str) -> None:
        """A new process with the current llm.yaml; on wrong settings, the last good ones."""
        logger.warning(f'The LLM gateway restarts: {reason}')
        written = self.store / 'settings.json'
        previous = written.read_bytes() if written.exists() else None
        with self.lock:
            if self.process is not None:
                _stop(self.process)
            try:
                self.process = self._launch(self._write_settings())
                return
            except Exception as error:  # noqa: BLE001 - any failure falls back below
                if previous is None:
                    raise
                logger.error(f'The LLM gateway did not start with {SETTINGS_FILE}: {error} '
                             'It keeps the previous settings.')
                written.write_bytes(previous)
            try:
                self.process = self._launch(written)
            except GatewayNotStarted:
                # The port may be taken now: another one, for the runs started from here on.
                self.port = _free_port()
                self.process = self._launch(written)
                os.environ['MAGE_LLM_URL'] = self.url

    def _watch(self) -> None:
        wait = RESTART_WAITS[0]
        started = time.monotonic()
        while not self.stopping.wait(WATCH_SECONDS):
            try:
                if self._settings_changed():
                    self._restart(f'{SETTINGS_FILE} changed')
                elif self.process is not None and self.process.poll() is not None:
                    if time.monotonic() - started >= STEADY_SECONDS:
                        wait = RESTART_WAITS[0]
                    if self.stopping.wait(wait):
                        return
                    self._restart(f'it stopped with code {self.process.returncode}')
                    wait = min(wait * 2, RESTART_WAITS[1])
                else:
                    continue
                started = time.monotonic()
            except Exception as error:  # noqa: BLE001 - the watcher keeps watching
                logger.error(f'The LLM gateway did not restart: {error}')

    def stop(self) -> None:
        self.stopping.set()
        with self.lock:
            if self.process is not None:
                _stop(self.process)


def _stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


_started: Dict[str, Gateway] = {}
_starting = threading.Lock()


def ensure_started(repo_path: Optional[str] = None) -> Optional[str]:
    """
    The gateway's URL: MAGE_LLM_URL when set, else this process's gateway for the project,
    started now when the project has llm.yaml. None without llm.yaml.
    """
    if os.getenv('MAGE_LLM_URL'):
        return os.environ['MAGE_LLM_URL']
    if repo_path is None:
        from mage_ai.settings.repo import get_repo_path

        repo_path = get_repo_path()
    if settings_path(repo_path) is None:
        return None
    with _starting:
        gateway = _started.get(repo_path)
        if gateway is None:
            gateway = Gateway(repo_path)
            gateway.start()
            _started[repo_path] = gateway
            import atexit

            atexit.register(gateway.stop)
            logger.info(f'The LLM gateway of {SETTINGS_FILE} listens on {gateway.url}.')
        os.environ['MAGE_LLM_URL'] = gateway.url
        os.environ['MAGE_LLM_TOKEN'] = gateway.token
        return gateway.url


def recorded_usage(repo_path: str, run: str) -> Optional[Dict]:
    """
    A run's LLM calls from the gateway's records (llm.db), read directly so the run page has
    them with no gateway running: calls, cached calls, tokens and cost, in all and per
    block. None when the project has no records or the run made no call.
    """
    import sqlite3

    path = store_dir(repo_path) / 'llm.db'
    if not run or not path.is_file():
        return None
    try:
        db = sqlite3.connect(f'{path.as_uri()}?mode=ro', uri=True, timeout=5)
        try:
            rows = db.execute(
                "SELECT COALESCE(block, ''), COUNT(*), SUM(cached), SUM(prompt_tokens), "
                "SUM(completion_tokens), SUM(cost_usd) FROM llm_calls "
                "WHERE run = ? AND status = 'ok' GROUP BY block ORDER BY block",
                (run,),
            ).fetchall()
        finally:
            db.close()
    except sqlite3.Error as error:
        logger.warning(f'The LLM records in {path} could not be read: {error}')
        return None
    if not rows:
        return None
    keys = ('calls', 'cached', 'prompt_tokens', 'completion_tokens', 'cost_usd')
    by_block = {block: dict(zip(keys, values)) for block, *values in rows}
    total = {key: sum(b[key] for b in by_block.values()) for key in keys}
    return dict(total, by_block=by_block)
