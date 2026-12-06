"""
Changing a worker safely: uv locks the change in a copy first, so the worker's own files
change only when the lock holds; why a lock failed, requirement checks and pyarrow.
"""
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError

from .base import _lock_packages


def _locked_copy(worker, pyproject: Optional[str] = None,
                 upgrade: Optional[List[str]] = None, python: Optional[str] = None) -> str:
    """
    Locks the worker in a temporary copy, with pyproject (the new pyproject.toml), python
    (its new .python-version, '' for none) and upgrade (["--upgrade"] or
    ["--upgrade-package", "name>=1.2"...]); returns the new uv.lock. Raises with uv's
    reason when it does not lock; the worker is not touched.
    """
    return _lock_in(Path(worker.definition), pyproject, upgrade=upgrade, python=python)


def _lock_in(definition: Path, pyproject: Optional[str] = None,
             upgrade: Optional[List[str]] = None, python: Optional[str] = None) -> str:
    """_locked_copy of a worker's folder, or of a new worker's before it exists."""
    with tempfile.TemporaryDirectory(prefix='mage_worker_') as directory:
        copy = Path(directory) / definition.name
        shutil.copytree(definition, copy, ignore=shutil.ignore_patterns('.venv'))
        if pyproject is not None:
            (copy / 'pyproject.toml').write_text(pyproject, encoding='utf-8')
        if python is not None:
            (copy / '.python-version').unlink(missing_ok=True)
            if python:
                (copy / '.python-version').write_text(f'{python}\n', encoding='utf-8')
        result = _uv_lock(copy, upgrade)
        if result.returncode != 0 and 'failed to parse `uv.lock`' in result.stderr.lower():
            # The worker's uv.lock is broken (an edit, a merge conflict): locked anew from
            # pyproject.toml, which is what saving the change writes anyway.
            (copy / 'uv.lock').unlink(missing_ok=True)
            result = _uv_lock(copy, upgrade)
        if result.returncode != 0:
            if environments._offline(result.stderr):
                raise PipelineEnvironmentError(
                    'uv could not reach the package index to lock the change; nothing '
                    'changed.')
            error = PipelineEnvironmentError(
                'uv could not lock the change, so nothing changed: '
                + _conflict(result.stderr, (copy / 'pyproject.toml').read_text(encoding='utf-8'))
                + _uv_output(result.stderr))
            # uv's own explanation, for _held.
            error.uv_reason = environments._resolver_reason(result.stderr)
            raise error
        return (copy / 'uv.lock').read_text(encoding='utf-8')


LOCK_TIMEOUT = 600


def _uv_lock(folder: Path, upgrade: Optional[List[str]] = None):
    """uv lock in folder; a lock that takes over LOCK_TIMEOUT seconds says so."""
    try:
        return subprocess.run(
            [environments._uv(), 'lock', '--project', str(folder), *(upgrade or [])],
            capture_output=True, text=True, timeout=LOCK_TIMEOUT, env=environments.uv_env(),
        )
    except subprocess.TimeoutExpired:
        raise PipelineEnvironmentError(
            f'uv took over {LOCK_TIMEOUT // 60} minutes to lock the packages and was stopped; '
            'nothing changed. A slow package index, or packages whose versions uv has to '
            'try one by one: give the large ones a version range.')


def _uv_output(stderr: str, lines: int = 40) -> str:
    """uv's own words after the summary, for the page's "Show uv's output": a blank line,
    then its last lines without the progress ones."""
    kept = [line.rstrip() for line in environments.plain(stderr).splitlines()
            if line.strip() and not line.strip().startswith(('Using ', 'Resolved ', 'Updating '))]
    return '\n\n' + '\n'.join(kept[-lines:]) if kept else ''


def _changes(old: Optional[str], new: str) -> List[Dict]:
    import column_atlas_native

    try:
        return json.loads(column_atlas_native.worker_lock_diff(old or '', new))
    except ValueError:
        # The old lock could not be read (a broken file): every package is new.
        return json.loads(column_atlas_native.worker_lock_diff('', new))


def _check_requirements(dependencies: List[str]) -> List[str]:
    from packaging.requirements import InvalidRequirement, Requirement

    checked = []
    for line in dependencies:
        text = (line or '').strip()
        if not text:
            continue
        try:
            Requirement(text)
        except InvalidRequirement as error:
            raise PipelineEnvironmentError(
                f'"{text}" is not a package requirement ({error}). Write a name with an '
                'optional version range, such as pandas>=2.2,<3 or feast[redis]==0.50.0.')
        checked.append(text)
    return checked


PYARROW_NOTE = ('pyarrow was added: tables reach a worker as Arrow, and pandas reads Arrow '
                'with pyarrow.')


def _with_pyarrow(dependencies: List[str]) -> Tuple[List[str], Optional[str]]:
    """
    The dependencies with pyarrow when they list pandas without it: a table reaches a worker
    as Arrow, which pandas reads only with pyarrow (Polars reads it itself). Without it, the
    first block that takes a table fails.
    """
    names = {(environments._requirement_name(d) or '').lower().replace('_', '-')
             for d in dependencies}
    if 'pandas' in names and 'pyarrow' not in names:
        return [*dependencies, 'pyarrow'], PYARROW_NOTE
    return dependencies, None


def _lacks_pyarrow(lock: str, python: str) -> bool:
    """Whether a lock installs pandas without pyarrow."""
    try:
        names = {p['name'] for p in json.loads(_lock_packages(lock, python))}
    except ValueError:
        return False
    return 'pandas' in names and 'pyarrow' not in names


def _conflict(stderr: str, pyproject: str) -> str:
    """
    Why uv could not lock, in one sentence where uv says which package needs what
    ("feast 0.68.0 needs pandas>=1.4.3,<3, and the worker lists pandas==3.1.1"), or that a
    version does not exist; else uv's own explanation (environments._resolver_reason).
    """
    import re
    import tomllib

    reason = environments._resolver_reason(stderr)
    text = ' '.join(reason.split())
    try:
        listed = [str(d) for d in (tomllib.loads(pyproject).get('project') or {}).get(
            'dependencies') or []]
    except tomllib.TOMLDecodeError:
        listed = []
    missing = re.search(r'there is no version of ([^\s,]+)', text, re.IGNORECASE)
    if missing:
        return f'There is no release {missing.group(1).rstrip(".")} on the package index.'
    needs = re.search(r'([A-Za-z0-9_.\-]+)==([^\s,]+) depends on ', text)
    if needs:
        return _held_reason(needs.group(1), needs.group(2), reason, listed)
    return reason


def _held_reason(name: str, latest: str, uv_reason: str, listed: List[str]) -> str:
    """
    Why the newest release of a package does not fit, in one sentence: what it needs and the
    listed package that rules it out, from uv's explanation ("feast==0.68.0 depends on
    pandas>=1.4.3,<3"); uv's own sentence when it says something else.
    """
    import re

    from packaging.utils import canonicalize_name

    text = ' '.join(uv_reason.split())
    needs = re.search(
        rf'{re.escape(name)}=={re.escape(latest)} depends on ([A-Za-z0-9_.\-\[\]]+)'
        r'((?:[<>=!~]=?[^,\s]+)(?:,[<>=!~]=?[^,\s]+)*)', text, re.IGNORECASE)
    if not needs:
        return f'{name} {latest} does not fit: {uv_reason}'
    other, spec = needs.group(1), needs.group(2).rstrip('.,')
    sentence = f'{name} {latest} needs {other}{spec}'
    if other.lower() == 'python':
        return sentence + ', and the worker runs another Python.'
    for line in listed:
        line_name = environments._requirement_name(str(line)) or ''
        if canonicalize_name(line_name) == canonicalize_name(other):
            return sentence + f', and the worker lists {line}.'
    return sentence + ', which another package rules out.'
