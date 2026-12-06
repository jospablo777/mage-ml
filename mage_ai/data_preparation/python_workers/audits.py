"""
Vulnerability audits of a worker's lock, cached and refreshed in the background.
"""
import json
import threading
import time
from pathlib import Path
from typing import Dict

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError
from mage_ai.shared import vulnerabilities

from .base import (
    AUDIT_SECONDS,
    _audits_lock,
    _audits_running,
    _digest,
    _lock_text,
    _worker,
    _write,
)
from .versions import held_back


def _audit_path(lock: str) -> Path:
    return environments.environments_dir() / 'audits' / f'{_digest(lock)[:32]}.json'


def cached_audit(worker) -> Dict:
    """The last security check of the worker's current lock: state 'clean', 'vulnerable',
    'unchecked' (never, or uv could not reach OSV) or 'stale' (older than AUDIT_SECONDS)."""
    lock = _lock_text(worker)
    if lock is None:
        return dict(state='unchecked', reason='The worker has no uv.lock yet.')
    try:
        report = json.loads(_audit_path(lock).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return dict(state='unchecked')
    summary = {k: report[k] for k in ('state', 'checked_at', 'advisories', 'fixable')
               if k in report}
    if time.time() - report.get('checked_at', 0) > AUDIT_SECONDS:
        summary['stale'] = True
    return summary


def audit(repo_path: str, alias: str, refresh: bool = False) -> Dict:
    """
    The worker's known vulnerabilities from uv audit (OSV): each vulnerable package with
    its advisories and the release that fixes them all. Kept per lock for AUDIT_SECONDS.
    """
    worker = _worker(repo_path, alias)
    lock = _lock_text(worker)
    if lock is None:
        return dict(name=worker.alias, state='unchecked', packages=[],
                    reason='The worker has no uv.lock yet.')
    path = _audit_path(lock)
    if not refresh:
        try:
            report = json.loads(path.read_text(encoding='utf-8'))
            if time.time() - report['checked_at'] <= AUDIT_SECONDS:
                return dict(report, name=worker.alias)
        except (OSError, ValueError, KeyError):
            pass
    try:
        found = vulnerabilities.audit(worker.definition, uv=environments._uv())
    except vulnerabilities.AuditError as error:
        reason = ('uv could not reach the vulnerability database (OSV).' if error.offline
                  else f'uv could not check the worker: {error}')
        return dict(name=worker.alias, state='unchecked', packages=[], reason=reason)
    packages = [
        dict(
            package=p.package, version=p.version, fix=p.fix, unfixed=p.unfixed,
            advisories=[a.__dict__ for a in p.advisories],
        )
        for p in found
    ]
    report = dict(
        state='vulnerable' if packages else 'clean',
        checked_at=time.time(),
        advisories=sum(len(p['advisories']) for p in packages),
        fixable=sum(1 for p in packages if p['fix']),
        packages=packages,
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    _write(path, json.dumps(report))
    return dict(report, name=worker.alias)


def audit_stale_in_background(repo_path: str) -> None:
    """Checks, one at a time in a thread, the workers whose last security check or held-back
    check is missing or old, so the Workers page and its badge are current without waiting
    on uv."""
    key = str(Path(repo_path).resolve())
    with _audits_lock:
        running = _audits_running.get(key)
        if running is not None and running.is_alive():
            return

        def run():
            for alias, worker in environments.named_workers(repo_path).items():
                # A worker removed or changed meanwhile is checked on the next visit.
                try:
                    if _lock_text(worker) is None:
                        continue
                    cached = cached_audit(worker)
                    if cached.get('state') == 'unchecked' or cached.get('stale'):
                        audit(repo_path, alias)
                    # Read from its cache when fresh; a new lock is checked once.
                    held_back(repo_path, alias)
                except (PipelineEnvironmentError, OSError, ValueError):
                    continue

        thread = threading.Thread(target=run, daemon=True, name='worker-audits')
        _audits_running[key] = thread
        thread.start()
