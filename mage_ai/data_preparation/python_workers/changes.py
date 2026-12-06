"""
Creating a worker, changing its packages or its pyproject.toml, and previews applied as they
were shown.
"""
import os
import secrets
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError

from .audits import audit
from .base import (
    PREVIEW_SECONDS,
    _digest,
    _lock_text,
    _previews,
    _previews_lock,
    _worker,
    _write,
)
from .locking import (
    _changes,
    _check_requirements,
    _conflict,
    _lacks_pyarrow,
    _lock_in,
    _locked_copy,
    _uv_lock,
    _uv_output,
    _with_pyarrow,
)
from .versions import _older_releases


def create(
    repo_path: str,
    name: str,
    template: str = 'empty',
    label: Optional[str] = None,
    description: Optional[str] = None,
    dependencies: Optional[List[str]] = None,
    python: Optional[str] = None,
    accept_older: bool = False,
    pyproject_text: Optional[str] = None,
) -> Dict:
    """
    Adds a worker: its pyproject.toml from a template (its packages replaced by
    dependencies when given), or the pyproject.toml people bring (pyproject_text: its
    packages, Python range and uv settings, with the worker's name and label, and pyarrow when
    it lists pandas), locked by uv in a scratch folder, and only then
    python_workers/<name>/ with both files, prepared in the background. A package that does
    not resolve leaves no worker behind. Unless accept_older, a lock with a package below
    its newest release that does not fit (_older_releases) adds nothing and comes back in
    confirm, for people to say whether to go on.
    """
    import tomlkit

    notes = []
    if dependencies is not None:
        dependencies, note = _with_pyarrow(_check_requirements(dependencies))
        if note:
            notes.append(note)
    with tempfile.TemporaryDirectory(prefix='mage_new_worker_') as directory:
        scratch = Path(directory)
        # new_worker checks the name and the template, and writes the pyproject.toml.
        folder = environments.new_worker(str(scratch), name, template, label=label,
                                         description=description)
        if environments.normalized_alias(name) in environments.named_workers(repo_path):
            raise PipelineEnvironmentError(f'A Python worker named {folder.name} exists already.')
        document = tomlkit.parse((folder / 'pyproject.toml').read_text(encoding='utf-8'))
        if pyproject_text is not None:
            document = _brought(document, pyproject_text, notes)
        if dependencies is not None:
            array = tomlkit.array()
            array.multiline(True)
            for dependency in dependencies:
                array.append(dependency)
            document['project']['dependencies'] = array
        if python:
            python = python.strip()
            if not python.replace('.', '').isdigit():
                raise PipelineEnvironmentError(
                    f'"{python}" is not a Python version, such as 3.12.')
            document['project']['requires-python'] = f'>={python}'
            (folder / '.python-version').write_text(f'{python}\n', encoding='utf-8')
        (folder / 'pyproject.toml').write_text(tomlkit.dumps(document), encoding='utf-8')
        result = _uv_lock(folder)
        if result.returncode != 0:
            reason = (
                'uv could not reach the package index.'
                if environments._offline(result.stderr)
                else _conflict(
                    result.stderr, (folder / 'pyproject.toml').read_text(encoding='utf-8')
                )
            )
            raise PipelineEnvironmentError(
                f'uv could not lock these packages, so no worker was added: {reason}'
                + _uv_output(result.stderr))
        if not accept_older:
            older = _older_releases(
                (folder / 'pyproject.toml').read_text(encoding='utf-8'),
                (folder / 'uv.lock').read_text(encoding='utf-8'),
                python or f'{sys.version_info.major}.{sys.version_info.minor}',
                lambda text: _lock_in(folder, text),
            )
            if older:
                return dict(name=folder.name, job=None, confirm=older, notes=notes)
        target = Path(repo_path) / environments.WORKERS_DIR / folder.name
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            raise PipelineEnvironmentError(f'{environments.WORKERS_DIR}/{folder.name} exists '
                                           'already.')
        # Within the project's file system in one step: the worker appears complete.
        staging = target.with_name(f'.{folder.name}.{os.getpid()}.new')
        shutil.copytree(folder, staging)
        os.replace(staging, target)
    return dict(name=folder.name, job=environments.start_prepare(repo_path, folder.name),
                notes=notes)


def _brought(template, text: str, notes: List[str]):
    """A pyproject.toml people bring, as a worker's: its name and MageML table from the
    template, and pyarrow with pandas (_with_pyarrow)."""
    import tomlkit

    try:
        document = tomlkit.parse(text)
    except Exception as error:
        raise PipelineEnvironmentError(f'The pyproject.toml is not valid TOML: {error}')
    project = document.get('project')
    if not isinstance(project, dict):
        raise PipelineEnvironmentError('The pyproject.toml needs a [project] table.')
    project['name'] = template['project']['name']
    project.setdefault('version', '0')
    packages, note = _with_pyarrow(_check_requirements(
        [str(d) for d in project.get('dependencies') or []]))
    if note:
        notes.append(note)
    array = tomlkit.array()
    array.multiline(True)
    for package in packages:
        array.append(package)
    project['dependencies'] = array
    tool = document.setdefault('tool', tomlkit.table())
    mageml = tool.setdefault('mageml', tomlkit.table())
    mageml['worker'] = template['tool']['mageml']['worker']
    return document


def update(
    repo_path: str,
    alias: str,
    dependencies: Optional[List[str]] = None,
    label: Optional[str] = None,
    description: Optional[str] = None,
    python: Optional[str] = None,
    combine: Optional[bool] = None,
    memory: Optional[str] = None,
    accept_older: bool = False,
) -> Dict:
    """
    Changes a worker's packages (dependencies, the full list), its Python, how people name
    it, whether it may be combined, or the memory its processes may use ('' for no limit).
    A change of packages or Python is locked in a copy first and then prepared; the result
    has the packages that moved and the prepare job. Unless accept_older, a change that
    would lock a package below its newest release because the newest does not fit changes
    nothing and comes back in confirm (_older_releases).
    """
    import tomlkit

    worker = _worker(repo_path, alias)
    folder = Path(worker.definition)
    document = tomlkit.parse((folder / 'pyproject.toml').read_text(encoding='utf-8'))
    project = document.setdefault('project', tomlkit.table())
    needs_lock = False
    upgrade: List[str] = []
    notes = []
    if dependencies is not None:
        checked, note = _with_pyarrow(_check_requirements(dependencies))
        if note:
            notes.append(note)
        # A package whose line changed gets the newest release its new line allows: uv lock
        # keeps a locked version that still fits, so "six" after "six==1.16.0" stayed 1.16.0.
        before = {environments._requirement_name(d): d.strip()
                  for d in project.get('dependencies') or []}
        for line in checked:
            name = environments._requirement_name(line)
            if name in before and before[name] != line:
                upgrade += ['--upgrade-package', name]
        names = {environments._requirement_name(d) for d in checked}
        own = (project.get('name') or '').lower().replace('_', '-').replace('.', '-')
        if own in names:
            project['name'] = f'mageml-worker-{worker.alias}'
        array = tomlkit.array()
        array.multiline(True)
        for dependency in checked:
            array.append(dependency)
        project['dependencies'] = array
        needs_lock = True
    if python is not None:
        python = python.strip()
        if python and not python.replace('.', '').isdigit():
            raise PipelineEnvironmentError(f'"{python}" is not a Python version, such as 3.12.')
        requires = project.get('requires-python')
        if python and requires:
            from packaging.specifiers import SpecifierSet

            allowed = SpecifierSet(str(requires))
            if not (allowed.contains(f'{python}.0') or allowed.contains(f'{python}.99')):
                project['requires-python'] = f'>={python}'
                notes.append(f'requires-python was {requires}, which excludes Python {python}; '
                             f'it is >={python} now.')
        needs_lock = True
    if memory:
        try:
            environments.parse_bytes(memory)
        except ValueError as error:
            raise PipelineEnvironmentError(f'Memory: {error}')
    if (label, description, combine, memory) == (None, None, None, None):
        settings = {}
    else:
        settings = document.setdefault('tool', tomlkit.table()).setdefault(
            'mageml', tomlkit.table()).setdefault('worker', tomlkit.table())
    for key, value in (('label', label), ('description', description)):
        if value is not None:
            if value.strip():
                settings[key] = value.strip()
            elif key in settings:
                del settings[key]
    if combine is not None:
        if combine:
            settings.pop('combine', None)
        else:
            settings['combine'] = False
    if memory is not None:
        if memory.strip():
            settings['memory'] = memory.strip()
        else:
            settings.pop('memory', None)
    text = tomlkit.dumps(document)
    result = dict(name=worker.alias, changes=[], job=None, notes=notes)
    if not needs_lock:
        # How people name it: no new lock, and the prepared environment stays valid.
        _write(folder / 'pyproject.toml', text)
        return result
    old_lock = _lock_text(worker)
    new_lock = _locked_copy(worker, text, python=python, upgrade=upgrade)
    if not accept_older:
        older = _older_releases(text, new_lock, python or worker.python,
                                lambda trial: _locked_copy(worker, trial, python=python),
                                old_lock=old_lock)
        if older:
            return dict(result, confirm=older)
    _write(folder / 'pyproject.toml', text)
    _write(folder / 'uv.lock', new_lock)
    if python is not None:
        (folder / '.python-version').unlink(missing_ok=True)
        if python:
            _write(folder / '.python-version', f'{python}\n')
    result['changes'] = _changes(old_lock, new_lock)
    result['job'] = environments.start_prepare(repo_path, worker.alias)
    return result


def save_pyproject(repo_path: str, alias: str, text: str, accept_older: bool = False) -> Dict:
    """
    Replaces the worker's pyproject.toml with text, as people edit it on the Workers page:
    refused when it is not TOML or names the project like one of its packages, locked in a
    copy first, then written with its new lock and prepared. Unless accept_older, a lock
    with a package newly below its newest release comes back in confirm, as in update.
    """
    import tomllib

    worker = _worker(repo_path, alias, broken_ok=True)
    try:
        parsed = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise PipelineEnvironmentError(f'pyproject.toml is not valid TOML: {error}.')
    project = parsed.get('project')
    if not isinstance(project, dict):
        raise PipelineEnvironmentError(
            'pyproject.toml needs a [project] table with its name, version and dependencies.')
    if not isinstance(project.get('name'), str) or not project['name'].strip():
        raise PipelineEnvironmentError(
            f'pyproject.toml\'s [project] needs a name, such as name = '
            f'"mageml-worker-{worker.alias}".')
    if not isinstance(project.get('dependencies', []), list):
        raise PipelineEnvironmentError(
            'dependencies in pyproject.toml is a list of packages, such as dependencies = '
            '["pandas", "scikit-learn>=1.5"].')
    _check_requirements(project.get('dependencies') or [])
    name = str(project.get('name') or '').lower().replace('_', '-').replace('.', '-')
    for dependency in project.get('dependencies') or []:
        if name and (environments._requirement_name(dependency) or '').replace('.', '-') == name:
            raise PipelineEnvironmentError(
                f'The project is named "{project["name"]}", like the package it needs, so uv '
                f'would take the project for the package: name it '
                f'"mageml-worker-{worker.alias}".')
    old_lock = _lock_text(worker)
    new_lock = _locked_copy(worker, text)
    if not accept_older:
        older = _older_releases(text, new_lock, worker.python,
                                lambda trial: _locked_copy(worker, trial), old_lock=old_lock)
        if older:
            return dict(name=worker.alias, changes=[], job=None, confirm=older)
    folder = Path(worker.definition)
    _write(folder / 'pyproject.toml', text)
    _write(folder / 'uv.lock', new_lock)
    notes = []
    if _lacks_pyarrow(new_lock, worker.python):
        notes.append('It installs pandas without pyarrow: a block that takes a table fails. '
                     'Add pyarrow to its dependencies.')
    return dict(name=worker.alias, changes=_changes(old_lock, new_lock), notes=notes,
                job=environments.start_prepare(repo_path, worker.alias))


def preview(
    repo_path: str,
    alias: str,
    packages: Optional[List[str]] = None,
    fix_vulnerabilities: bool = False,
) -> Dict:
    """
    What updating a worker would change, without changing it: every package to the newest
    release its ranges allow, the packages named, or the releases that fix its known
    vulnerabilities. Returns an id to apply it with, the packages that move, and for fixes
    those that stay because another package's range holds them back (uv's reason).
    """
    worker = _worker(repo_path, alias)
    old_lock = _lock_text(worker)
    if old_lock is None:
        raise PipelineEnvironmentError(
            f'Python worker {worker.alias} has no uv.lock: add a package to lock it first.')
    held: List[Dict] = []
    if fix_vulnerabilities:
        report = audit(repo_path, alias)
        targets = [(p['package'], p['fix']) for p in report['packages'] if p['fix']]
        if not targets:
            return dict(id=None, name=worker.alias, changes=[], held=[],
                        message='Nothing to fix: no known vulnerability has a fixed release.')
        upgrade = []
        for name, version in targets:
            upgrade += ['--upgrade-package', f'{name}>={version}']
        try:
            new_lock = _locked_copy(worker, upgrade=upgrade)
        except PipelineEnvironmentError:
            # One held package should not keep the others back: each alone, then the ones
            # that locked together.
            fixable = []
            for name, version in targets:
                try:
                    _locked_copy(worker, upgrade=['--upgrade-package', f'{name}>={version}'])
                    fixable.append((name, version))
                except PipelineEnvironmentError as error:
                    held.append(dict(package=name, to=version, reason=str(error)))
            upgrade = []
            for name, version in fixable:
                upgrade += ['--upgrade-package', f'{name}>={version}']
            new_lock = _locked_copy(worker, upgrade=upgrade) if upgrade else old_lock
    elif packages:
        upgrade = []
        for name in packages:
            upgrade += ['--upgrade-package', name]
        new_lock = _locked_copy(worker, upgrade=upgrade)
    else:
        new_lock = _locked_copy(worker, upgrade=['--upgrade'])
    changes = _changes(old_lock, new_lock)
    if not changes:
        return dict(id=None, name=worker.alias, changes=[], held=held,
                    message='Every package is at the newest release its ranges allow.'
                    if not fix_vulnerabilities else 'Nothing could be fixed.')
    token = secrets.token_urlsafe(12)
    with _previews_lock:
        now = time.time()
        for key in [k for k, v in _previews.items() if now - v['at'] > PREVIEW_SECONDS]:
            _previews.pop(key, None)
        _previews[token] = dict(
            at=now, repo=str(Path(repo_path).resolve()), name=worker.alias,
            base=_digest(old_lock), lock=new_lock,
        )
    return dict(id=token, name=worker.alias, changes=changes, held=held)


def apply(repo_path: str, token: str) -> Dict:
    """Writes the lock a preview showed and prepares the worker; refused when the worker's
    lock changed since the preview, or the preview is too old."""
    with _previews_lock:
        shown = _previews.pop(token, None)
    if shown is None or time.time() - shown['at'] > PREVIEW_SECONDS:
        raise PipelineEnvironmentError('This preview has expired: preview the update again.')
    if shown['repo'] != str(Path(repo_path).resolve()):
        raise PipelineEnvironmentError('This preview belongs to another project.')
    worker = _worker(repo_path, shown['name'])
    if _digest(_lock_text(worker)) != shown['base']:
        raise PipelineEnvironmentError(
            f'Python worker {worker.alias} changed since the preview: preview it again.')
    _write(Path(worker.definition) / 'uv.lock', shown['lock'])
    return dict(name=worker.alias, job=environments.start_prepare(repo_path, worker.alias))
