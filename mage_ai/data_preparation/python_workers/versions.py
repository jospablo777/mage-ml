"""
Packages a worker's lock holds back from their newest release, and why; older releases a
change would lock.
"""
import json
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError

from .base import AUDIT_SECONDS, _digest, _lock_packages, _lock_text, _worker, _write
from .locking import _held_reason, _locked_copy

# Checked at most this many listed packages per lock: each is one uv lock.
HELD_BACK_CHECKS = 10


def _held_back_path(lock: str, pyproject: str) -> Path:
    return (environments.environments_dir() / 'held_back'
            / f'{_digest(lock + pyproject)[:32]}.json')


def held_back(repo_path: str, alias: str, refresh: bool = False) -> Dict:
    """
    The listed packages locked below their newest release although their own line allows
    it: uv chose an older release because the newest does not fit the other packages (or
    the worker's Python). With an old release whose requirements were written before the
    other package's new major version (feast 0.20.0 lists pandas>=1 and locks with pandas 3;
    feast 0.68.0 needs pandas<3) the lock resolves and the code breaks, so each is named
    with why: uv's answer when a copy is locked with the newest release required. A package
    whose newest release locks is only behind (an update brings it). Kept per lock and
    pyproject.toml for AUDIT_SECONDS.
    """
    worker = _worker(repo_path, alias)
    lock = _lock_text(worker)
    if lock is None:
        return dict(name=worker.alias, state='unchecked', packages=[],
                    reason='The worker has no uv.lock yet.')
    pyproject = (Path(worker.definition) / 'pyproject.toml').read_text(encoding='utf-8')
    try:
        _lock_packages(lock, worker.python)
    except ValueError as error:
        return dict(name=worker.alias, state='unchecked', packages=[],
                    reason=f'{worker.relative_definition()}/{error}')
    path = _held_back_path(lock, pyproject)
    if not refresh:
        try:
            report = json.loads(path.read_text(encoding='utf-8'))
            if time.time() - report['checked_at'] <= AUDIT_SECONDS:
                return dict(report, name=worker.alias)
        except (OSError, ValueError, KeyError):
            pass
    packages, unreachable = _held(pyproject, lock, worker.python,
                                  lambda trial: _locked_copy(worker, trial))
    report = dict(
        state='held' if any(p['state'] == 'held' for p in packages) else 'current',
        checked_at=time.time(),
        packages=packages,
    )
    if unreachable:
        report['reason'] = ('The package index could not be reached for '
                            + ', '.join(unreachable) + '.')
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        _write(path, json.dumps(report))
    return dict(report, name=worker.alias)


def _held(pyproject: str, lock: str, python: str, lock_trial) -> Tuple[List[Dict], List[str]]:
    """
    held_back's check of a pyproject.toml and its lock: lock_trial(text) locks a copy with
    text as its pyproject.toml, raising when it does not lock. Returns the packages found
    and the ones the package index did not answer for.
    """
    import tomlkit
    from packaging.requirements import InvalidRequirement, Requirement
    from packaging.utils import canonicalize_name
    from packaging.version import InvalidVersion, Version

    from mage_ai.data_preparation import package_index

    locked = {
        canonicalize_name(p['name']): p['version']
        for p in json.loads(_lock_packages(lock, python))
    }
    document = tomlkit.parse(pyproject)
    listed = list(document.get('project', {}).get('dependencies') or [])
    candidates, unreachable = [], []
    for index, line in enumerate(listed):
        try:
            requirement = Requirement(str(line))
        except InvalidRequirement:
            continue
        name = canonicalize_name(requirement.name)
        version = locked.get(name)
        if requirement.url or requirement.marker or not version:
            continue
        try:
            found = package_index.releases(name)
        except package_index.PackageIndexError:
            unreachable.append(name)
            continue
        latest = found.get('latest')
        try:
            behind = latest and Version(version) < Version(latest)
        except InvalidVersion:
            continue
        # A line that leaves the newest release out keeps the package where it was asked.
        if behind and requirement.specifier.contains(latest, prereleases=True):
            candidates.append((index, requirement, name, version, found))
    packages = []
    for index, requirement, name, version, found in candidates[:HELD_BACK_CHECKS]:
        latest = found['latest']
        extras = f'[{",".join(sorted(requirement.extras))}]' if requirement.extras else ''
        trial = tomlkit.parse(pyproject)
        trial['project']['dependencies'][index] = f'{requirement.name}{extras}>={latest}'
        entry = dict(
            package=name, locked=version, latest=latest,
            locked_uploaded=(found.get('uploaded') or {}).get(version),
            latest_uploaded=(found.get('uploaded') or {}).get(latest),
            behind=(found['versions'].index(version) if version in found['versions'] else None),
        )
        try:
            lock_trial(tomlkit.dumps(trial))
        except PipelineEnvironmentError as error:
            uv_reason = getattr(error, 'uv_reason', None)
            if uv_reason is None:
                # The package index did not answer.
                unreachable.append(name)
                continue
            entry.update(state='held', uv_reason=uv_reason,
                         reason=_held_reason(name, latest, uv_reason, listed))
        else:
            entry.update(state='behind', reason=(
                f'{latest} fits the other packages: check for updates to move to it.'))
        packages.append(entry)
    return packages, unreachable


def _older_releases(pyproject: str, lock: str, python: str, lock_trial,
                    old_lock: Optional[str] = None) -> List[Dict]:
    """
    The packages a change would lock below their newest release because the newest does
    not fit (_held, state held), with the question to ask: "uv would lock feast 0.20.0 from
    April 2022, 4 years old; the newest is 0.68.0...". A package held at the same version
    before the change was already accepted and is not asked about again.
    """
    from packaging.utils import canonicalize_name

    packages, _ = _held(pyproject, lock, python, lock_trial)
    before = {}
    if old_lock:
        try:
            before = {canonicalize_name(p['name']): p['version']
                      for p in json.loads(_lock_packages(old_lock, python))}
        except ValueError:
            before = {}
    older = []
    for package in packages:
        if package['state'] != 'held' or before.get(package['package']) == package['locked']:
            continue
        age = _age(package.get('locked_uploaded'))
        newest = _month(package.get('latest_uploaded'))
        package['question'] = (
            f"uv would lock {package['package']} {package['locked']}"
            + (f' from {_month(package["locked_uploaded"])}' if package.get('locked_uploaded')
               else '')
            + (f', {age} old' if age else '')
            + f"; the newest is {package['latest']}"
            + (f' ({newest})' if newest else '')
            + f". {package['reason']}"
        )
        older.append(package)
    return older


def _month(iso: Optional[str]) -> Optional[str]:
    from datetime import datetime

    try:
        return datetime.fromisoformat(iso.replace('Z', '+00:00')).strftime('%B %Y')
    except (AttributeError, ValueError):
        return None


def _age(iso: Optional[str]) -> Optional[str]:
    """How long ago a release came out, in years or months: "4 years"."""
    from datetime import datetime, timezone

    try:
        then = datetime.fromisoformat(iso.replace('Z', '+00:00'))
    except (AttributeError, ValueError):
        return None
    months = int((datetime.now(timezone.utc) - then).days / 30.44)
    if months >= 24:
        return f'{months // 12} years'
    if months >= 12:
        return '1 year'
    return f'{months} months' if months >= 2 else None


def cached_held_back(worker) -> List[str]:
    """The packages the last check of the worker's lock found held back; none unchecked."""
    lock = _lock_text(worker)
    if lock is None:
        return []
    try:
        pyproject = (Path(worker.definition) / 'pyproject.toml').read_text(encoding='utf-8')
        report = json.loads(_held_back_path(lock, pyproject).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return []
    return [p['package'] for p in report.get('packages') or [] if p.get('state') == 'held']
