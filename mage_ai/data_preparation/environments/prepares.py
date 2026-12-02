"""
Prepares in the background, one at a time per project, and waiting for them.
"""
import threading
import time
from pathlib import Path
from typing import Dict, Optional

from .base import PipelineEnvironmentError, _uv, normalized_alias
from .builds import (
    _check_project_name,
    _prepare_jobs,
    _prepare_jobs_lock,
    _run,
    prepare,
)
from .workers import named_workers


def start_prepare(repo_path: str, alias: str, lock: bool = False) -> Dict:
    """Prepares the worker in a thread; a prepare of it already running is returned. With
    lock, uv lock writes its uv.lock first (a new worker)."""
    worker = named_workers(repo_path).get(normalized_alias(alias))
    if worker is None:
        raise PipelineEnvironmentError(f'There is no Python worker {alias}.')
    key = (str(Path(repo_path).resolve()), worker.alias)
    with _prepare_jobs_lock:
        running = _prepare_jobs.get(key)
        if running and running['state'] == 'running':
            return dict(running, lines=list(running['lines']))
        job = dict(name=worker.alias, lines=[], problems=[], state='running',
                   started_at=time.time())
        _prepare_jobs[key] = job

    def log(line: str):
        with _prepare_jobs_lock:
            job['lines'].append(line)

    def run():
        try:
            if lock:
                _check_project_name(worker)
                log(f'Locking {worker.relative_definition()} with uv.')
                _run([_uv(), 'lock', '--project', worker.definition], log)
                prepared = named_workers(repo_path)[worker.alias]
            else:
                prepared = worker
            prepare(prepared, log=log)
            state, problems = 'completed', []
        except PipelineEnvironmentError as error:
            state, problems = 'failed', [str(error)]
        except Exception as error:
            state, problems = 'failed', [f'Preparing stopped on an error: {error}']
        with _prepare_jobs_lock:
            job.update(finished_at=time.time(), problems=problems, state=state)

    threading.Thread(target=run, daemon=True, name=f'prepare-{worker.alias}').start()
    with _prepare_jobs_lock:
        return dict(job, lines=list(job['lines']))


def wait_for_prepares(timeout: float = 600) -> bool:
    """Waits until no prepare job runs (tests, so one's thread never outlives it); whether
    they all ended in time."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        with _prepare_jobs_lock:
            if not any(job['state'] == 'running' for job in _prepare_jobs.values()):
                return True
        time.sleep(0.1)
    return False


def wait_for_prepare(repo_path: str, alias: str, timeout: float = 120) -> bool:
    """Waits until a running prepare of the worker ends; whether none runs now."""
    key = (str(Path(repo_path).resolve()), normalized_alias(alias))
    deadline = time.time() + timeout
    while True:
        with _prepare_jobs_lock:
            job = _prepare_jobs.get(key)
            if not job or job['state'] != 'running':
                return True
        if time.time() >= deadline:
            return False
        time.sleep(0.1)


def prepare_job(repo_path: str, alias: str) -> Optional[Dict]:
    key = (str(Path(repo_path).resolve()), normalized_alias(alias))
    with _prepare_jobs_lock:
        job = _prepare_jobs.get(key)
        return dict(job, lines=list(job['lines'])) if job else None
