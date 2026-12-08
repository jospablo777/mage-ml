"""
Python workers that run as one environment in MageML runs (python-workers.mdx, "Workers
that run as one").

Workers whose packages resolve together at the versions their own locks hold
(manage.combine_check: "same") are built once as a merged environment, and a pipeline run's
blocks in any of them run there: one warm worker process and one cold start instead of one
per worker. Exported services already merge them (export/project.py); the notebook keeps
each worker apart, so what you run by hand is what the worker declares.

Checking and building take seconds to minutes, so they never happen on a run's path: the
scheduler (when a run starts) and the server (Check now) call refresh(), which checks and
builds in a thread of that long-lived process and writes the result to a status file under
the environments folder. A run only reads it (merged_for): a ready merged environment is
used, anything else runs the workers apart, as before, and the block's log says which and
why. A merge can make a run faster; it can never fail one that would pass apart.

Same versions are not enough: one worker's extra packages can break another's (plugins,
entry points, optional dependencies a library looks for, as pandas 3 and feast). So a built
merge imports all its packages; one that fails there and imports in its own worker's
environment means the ecosystems clash, and the workers stay apart (state "conflict").

Off: MAGE_WORKER_MERGE=off for the server, worker_merge: false in a pipeline's
metadata.yaml, combine = false under a worker's [tool.mageml.worker].
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import platform
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

from .base import (
    MARKER,
    Environment,
    NamedWorker,
    PipelineEnvironmentError,
    _uv_version,
    environments_dir,
)

logger = logging.getLogger(__name__)

MERGE_ENV = 'MAGE_WORKER_MERGE'
# An "unchecked" answer (the package index unreachable) or a failed build is tried again
# after this long; any other answer stands until a member's lock changes (a new key).
RETRY_SECONDS = float(os.getenv('MAGE_WORKER_MERGE_RETRY_SECONDS') or 3600)

_inflight: set = set()
_inflight_lock = threading.Lock()


@dataclass(frozen=True)
class MergedWorker(Environment):
    """
    The merged environment of some Python workers, as one block of one of them runs in it.
    Its identity is the Environment's (Python and the exact versions), so every block of the
    group, in any pipeline, shares one environment and one warm worker pool. worker is the
    block's own worker: its memory limit and its name in messages.
    """

    members: Tuple[str, ...] = ()
    names: Tuple[str, ...] = ()
    worker: Optional[NamedWorker] = None

    @property
    def alias(self) -> str:
        return self.worker.alias if self.worker else '+'.join(self.members)

    @property
    def display_name(self) -> str:
        return ' + '.join(self.names)

    @property
    def memory_limit(self) -> Optional[int]:
        return self.worker.memory_limit if self.worker else None

    def relative_definition(self) -> str:
        return self.worker.relative_definition() if self.worker else ''


def enabled(pipeline=None) -> bool:
    if (os.getenv(MERGE_ENV) or 'on').lower() in ('0', 'off', 'false', 'no'):
        return False
    return getattr(pipeline, 'worker_merge', None) is not False


def group_key(workers: Iterable[NamedWorker]) -> str:
    """The key of a group of workers: their aliases, lock digests and Python, uv and the
    platform. A member's lock that changes makes a new key, so a stale merge is never used."""
    payload = json.dumps(dict(
        version=1,
        workers=sorted((w.alias, w.digest, w.python) for w in workers),
        platform=f'{sys.platform}-{platform.machine()}',
        uv=_uv_version(),
    ), sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()[:24]


def _status_dir() -> Path:
    return environments_dir() / 'merges'


def _status_path(key: str) -> Path:
    return _status_dir() / f'{key}.json'


def read_status(key: str) -> Optional[Dict]:
    try:
        return json.loads(_status_path(key).read_text(encoding='utf-8'))
    except (FileNotFoundError, ValueError):
        return None


def _write_status(key: str, status: Dict) -> None:
    folder = _status_dir()
    folder.mkdir(parents=True, exist_ok=True)
    path = _status_path(key)
    temporary = path.with_name(f'.{path.name}.{os.getpid()}.writing')
    temporary.write_text(json.dumps(status, indent=2) + '\n', encoding='utf-8')
    os.replace(temporary, path)


def pipeline_workers(pipeline) -> Dict[str, NamedWorker]:
    """The named Python workers the pipeline's blocks run in, by alias."""
    from .workers import named_workers, worker_selection

    try:
        workers = named_workers(pipeline.repo_path)
    except PipelineEnvironmentError:
        return {}
    used = {}
    for block in (getattr(pipeline, 'blocks_by_uuid', None) or {}).values():
        if str(getattr(block.language, 'value', block.language)) != 'python':
            continue
        try:
            alias = worker_selection(block)
        except PipelineEnvironmentError:
            continue
        if alias and alias in workers:
            used[alias] = workers[alias]
    return used


def candidate_groups(workers: Dict[str, NamedWorker]) -> List[List[NamedWorker]]:
    """The groups worth checking: the workers that may combine, by Python version, two or
    more each. Which of them resolve together is the check's answer."""
    by_python: Dict[str, List[NamedWorker]] = {}
    for worker in sorted(workers.values(), key=lambda w: w.alias):
        if worker.combine:
            by_python.setdefault(worker.python, []).append(worker)
    return [group for group in by_python.values() if len(group) >= 2]


def _names(names: List[str]) -> str:
    """'A', 'A and B', 'A, B and C': as the pipeline settings say them."""
    names = list(names)
    return names[0] if len(names) == 1 else f'{", ".join(names[:-1])} and {names[-1]}'


def _merged(group: List[NamedWorker], status: Dict, worker: NamedWorker) -> MergedWorker:
    return MergedWorker(
        python=group[0].python,
        requirements=(),
        pins=tuple(status.get('pins') or ()),
        members=tuple(w.alias for w in group),
        names=tuple(w.display_name for w in group),
        worker=worker,
    )


def _pins(resolved: str) -> List[str]:
    """The exact requirement lines of a uv pip compile output."""
    lines = []
    for line in resolved.splitlines():
        line = line.split('#', 1)[0].strip()
        if line and not line.startswith('-'):
            lines.append(line)
    return lines


def merged_for(pipeline, worker: NamedWorker) -> Tuple[Optional[MergedWorker], Optional[str]]:
    """
    For a block of the pipeline in worker, in a pipeline run: the merged environment to run
    it in, when one is ready, and the line its log gets either way (None when the worker is
    the pipeline's only one, or merging is off). Reads status files only.
    """
    if not enabled(pipeline) or not worker.combine:
        return None, None
    workers = pipeline_workers(pipeline)
    if worker.alias not in workers:
        return None, None
    for group in candidate_groups(workers):
        if worker.alias not in {w.alias for w in group}:
            continue
        key = group_key(group)
        status = read_status(key)
        names = _names(w.display_name for w in group)
        if status is None:
            return None, (f'Python workers {names} run apart: MageML is checking whether '
                          'they can run as one.')
        for sub in [status] + list(status.get('groups') or []):
            members = sub.get('members') or []
            if worker.alias not in members or sub.get('state') != 'ready':
                continue
            chosen = [w for w in group if w.alias in members]
            merged = _merged(chosen, sub, worker)
            if not (merged.directory / MARKER).is_file():
                break
            joined = _names(w.display_name for w in chosen)
            return merged, f'Python workers {joined} run as one: same package versions.'
        reason = status.get('reason') or status.get('state') or 'not checked'
        return None, f'Python workers {names} run apart: {reason}'
    return None, None


def refresh(pipeline, wait: bool = False) -> List[str]:
    """
    Checks and builds the merged environments of the pipeline's workers that have no
    current status, in a thread (or here with wait); returns the keys it started. Called by
    the scheduler when a run starts and by the server on request; never by a run.
    """
    if not enabled(pipeline):
        return []
    started = []
    for group in candidate_groups(pipeline_workers(pipeline)):
        key = group_key(group)
        status = read_status(key)
        if status and not _due(status):
            continue
        with _inflight_lock:
            if key in _inflight:
                continue
            _inflight.add(key)
        started.append(key)
        args = (pipeline.repo_path, group, key)
        if wait:
            _check_and_build(*args)
        else:
            threading.Thread(target=_check_and_build, args=args, daemon=True,
                             name=f'worker-merge-{key[:8]}').start()
    return started


def forget(key: str) -> None:
    """Drops a group's status, so the next refresh checks it again (Check now)."""
    try:
        _status_path(key).unlink()
    except FileNotFoundError:
        pass


def _due(status: Dict) -> bool:
    if status.get('state') in ('unchecked', 'failed'):
        return time.time() - float(status.get('checked_at') or 0) >= RETRY_SECONDS
    return False


def _check_and_build(repo_path: str, group: List[NamedWorker], key: str) -> None:
    try:
        status = _check(repo_path, group)
        _write_status(key, status)
    except Exception as error:
        logger.exception('Checking whether Python workers %s can run as one failed',
                         ', '.join(w.alias for w in group))
        _write_status(key, dict(
            members=[w.alias for w in group], state='failed', checked_at=time.time(),
            reason=f'the check failed ({type(error).__name__}: {error}).'))
    finally:
        with _inflight_lock:
            _inflight.discard(key)


def _check(repo_path: str, group: List[NamedWorker]) -> Dict:
    """The status of a group: ready (built), or why not, with the subgroups that are."""
    from .builds import ensure
    from .manage import combine_check

    def one(members: List[NamedWorker]) -> Dict:
        answer = combine_check(repo_path, [w.alias for w in members])
        status = dict(members=[w.alias for w in members], state=answer.get('state'),
                      checked_at=time.time(), saved_bytes=answer.get('saved_bytes'))
        if answer.get('state') == 'same' and answer.get('resolved'):
            status['pins'] = _pins(answer['resolved'])
            try:
                merged = _merged(members, status, None)
                python = ensure(merged, log=lambda line: None)
                clashes = _clashes(python, status['pins'], members)
                if clashes:
                    status.update(state='conflict', reason=_clash_reason(clashes))
                else:
                    status['state'] = 'ready'
            except Exception as error:
                status.update(state='failed', reason=(
                    f'building their environment failed ({type(error).__name__}: {error}).'))
        else:
            status['reason'] = _reason(answer, members)
        return status

    top = one(group)
    if top['state'] == 'ready' or top['state'] in ('unchecked', 'failed') or len(group) < 3:
        return top
    # The whole group does not resolve at its versions: the pairs that do, greedily in name
    # order, as the export groups them.
    groups: List[List[NamedWorker]] = []
    statuses: Dict[Tuple[str, ...], Dict] = {}
    for worker in group:
        for current in groups:
            answer = one(current + [worker])
            if answer['state'] == 'ready':
                current.append(worker)
                statuses[tuple(w.alias for w in current)] = answer
                break
        else:
            groups.append([worker])
    top['groups'] = [statuses[tuple(w.alias for w in g)] for g in groups if len(g) >= 2]
    return top


TABLE_LIBRARIES = ('pandas', 'polars', 'pyarrow')


def table_libraries(worker: NamedWorker) -> Optional[List[str]]:
    """
    The table libraries a worker's own lock has. A block reads its input tables with what its
    Python has (worker.read_input); in a merged environment that is every member's, so a
    pandas-only block received Polars tables (CI, 2026-12-08). The block's request names its
    own worker's, and it reads as it does apart. None when the lock cannot be read.
    """
    import tomllib

    try:
        with open(Path(worker.definition) / 'uv.lock', 'rb') as file:
            names = {str(p.get('name', '')).lower() for p in tomllib.load(file).get('package', [])}
    except (OSError, tomllib.TOMLDecodeError):
        return None
    return [name for name in TABLE_LIBRARIES if name in names]


def _import_failures(python, pins: List[str]) -> Optional[Dict[str, str]]:
    """
    Imports the packages of pins installed in an environment, in one process, as a worker's
    prepare does (builds._import_once); returns module: error for those that fail, None when
    it could not tell (a timeout). It is also the warm-up: the first load of new native
    libraries took 11.7 s on macOS (13.4 s for the first merged run), 0.2 s after.
    """
    import subprocess

    from .base import _requirement_name
    from .builds import _IMPORT_ONCE

    names = [n for n in (_requirement_name(pin) for pin in pins) if n]
    try:
        result = subprocess.run([str(python), '-c', _IMPORT_ONCE, json.dumps(names)],
                                capture_output=True, text=True, timeout=600)
    except (OSError, subprocess.SubprocessError):
        return None
    failures = {}
    for line in result.stdout.splitlines():
        module, _, error = line.partition(': ')
        if module and error:
            failures[module.strip()] = error.strip()
    return failures


def _clashes(python, pins: List[str], members: List[NamedWorker]) -> Dict[str, str]:
    """
    The modules that import in their own worker's environment and fail in the merged one,
    with the merged error. A module that fails apart too (it needs a GPU or credentials) is
    not the merge's doing. Building the members' own environments costs time only when
    something failed, and it happens in this background check, never in a run.
    """
    from .builds import ensure

    merged = _import_failures(python, pins)
    if not merged:
        return {}
    apart: set = set()
    for member in members:
        own = _import_failures(ensure(member, log=lambda line: None), pins)
        if own is None:
            # Not known apart: count every merged failure as the merge's, to stay safe.
            return merged
        apart.update(own)
    return {module: error for module, error in merged.items() if module not in apart}


def _clash_reason(clashes: Dict[str, str]) -> str:
    shown = '; '.join(f'{module}: {error}'[:200] for module, error in
                      sorted(clashes.items())[:3])
    more = f' and {len(clashes) - 3} more' if len(clashes) > 3 else ''
    return ('their packages do not work together: with all of them installed, '
            f'{shown}{more}, which import in their own workers. They run apart.')


def _reason(answer: Dict, members: List[NamedWorker]) -> str:
    state = answer.get('state')
    if state == 'changes':
        moved = []
        for alias, changes in (answer.get('changes') or {}).items():
            for change in (changes or [])[:2]:
                if isinstance(change, dict):
                    moved.append(f'{change.get("package")} {change.get("from")} to '
                                 f'{change.get("to")} in {alias}')
        detail = f' ({", ".join(moved)})' if moved else ''
        return f'they resolve together only if some versions change{detail}.'
    if answer.get('reason'):
        return str(answer['reason']).rstrip('.') + '.'
    return f'{state or "not checked"}.'


def describe(pipeline) -> Dict:
    """
    What the pipeline settings show (api PythonWorkerCombinationResource): whether merging
    is on for the server and the pipeline, and for each group of the pipeline's workers its
    state, in words people read: ready (pipeline runs use one environment), preparing,
    failed or apart, with the reason.
    """
    server = (os.getenv(MERGE_ENV) or 'on').lower() not in ('0', 'off', 'false', 'no')
    groups = []
    for group in candidate_groups(pipeline_workers(pipeline)):
        key = group_key(group)
        status = read_status(key) or {}
        with _inflight_lock:
            preparing = key in _inflight
        entry = dict(members=[w.alias for w in group],
                     names=[w.display_name for w in group])
        ready = [s for s in [status] + list(status.get('groups') or [])
                 if s.get('state') == 'ready']
        if ready:
            members = ready[0].get('members') or []
            built = (_merged([w for w in group if w.alias in members], ready[0], None)
                     .directory / MARKER).is_file()
            entry.update(state='ready' if built else 'preparing', ready_members=members,
                         saved_bytes=ready[0].get('saved_bytes'))
            if len(members) < len(group):
                entry['reason'] = status.get('reason')
        elif preparing or not status:
            entry['state'] = 'preparing'
        else:
            entry.update(state=status.get('state') or 'failed', reason=status.get('reason'),
                         checked_at=status.get('checked_at'))
        groups.append(entry)
    return dict(server=server, pipeline=getattr(pipeline, 'worker_merge', None) is not False,
                groups=groups)
