"""
Named Python workers: finding them in the project, their Python and size, and which worker a
block runs in.
"""
import hashlib
import os
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .base import (
    BUILTIN_WORKERS,
    WORKERS_DIR,
    NamedWorker,
    PipelineEnvironmentError,
    normalized_alias,
    parse_bytes,
)


def named_workers(repo_path: str) -> Dict[str, NamedWorker]:
    """
    The project's Python workers, by alias: the normalized name of the worker's folder,
    python_workers/<name>/. Its [project].name is free, so a worker named feast can depend
    on feast (_check_project_name). A worker that cannot be read is left out, and only it:
    broken_workers says why.
    """
    return _scan_workers(repo_path)[0]


def broken_workers(repo_path: str) -> Dict[str, Dict[str, str]]:
    """
    The workers named_workers leaves out, by alias, with why: a pyproject.toml that is not
    TOML, a memory setting that is not a size, two folders with one name. One broken
    worker keeps every other one working; a block that selects it says why it cannot run.
    """
    return _scan_workers(repo_path)[1]


def _worker_folders(root: Path) -> List[Path]:
    """
    The folders of root that define a worker. A hidden one is not a worker: adding a worker
    copies it to `.<name>.<pid>.new` first, and a scan that listed that folder read it after
    it moved (I-634).
    """
    return sorted(
        p for p in root.iterdir()
        if not p.name.startswith('.') and (p / 'pyproject.toml').is_file()
    )


def _scan_workers(repo_path: str) -> Tuple[Dict[str, NamedWorker], Dict[str, Dict[str, str]]]:
    import tomllib

    root = Path(repo_path) / WORKERS_DIR
    workers: Dict[str, NamedWorker] = {}
    broken: Dict[str, Dict[str, str]] = {}
    if not root.is_dir():
        return workers, broken
    for folder in _worker_folders(root):
        relative = f'{WORKERS_DIR}/{folder.name}'
        alias = normalized_alias(folder.name)
        if alias in workers or alias in broken:
            # Neither runs a block: which one was meant is not known.
            first = workers.pop(alias, None)
            other = first.relative_definition() if first else broken[alias]['definition']
            broken[alias] = dict(definition=relative, reason=(
                f'Python workers {other} and {relative} are both named {alias}; folder names '
                'compare without case, "-", "_" or ".". Rename one of the folders.'))
            continue
        lock = folder / 'uv.lock'
        try:
            raw = (folder / 'pyproject.toml').read_bytes()
            lock_bytes = lock.read_bytes() if lock.is_file() else b''
            parsed = tomllib.loads(raw.decode('utf-8'))
        except FileNotFoundError:
            # Removed while the folder was scanned.
            continue
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
            broken[alias] = dict(definition=relative,
                                 reason=f'{relative}/pyproject.toml cannot be read: {error}.')
            continue
        digest = hashlib.sha256()
        digest.update(environment_bytes(raw))
        digest.update(lock_bytes)
        version_file = folder / '.python-version'
        project = parsed.get('project') if isinstance(parsed.get('project'), dict) else {}
        python = (version_file.read_text(encoding='utf-8').strip() if version_file.is_file()
                  else _worker_python(project.get('requires-python')))
        tool = parsed.get('tool') if isinstance(parsed.get('tool'), dict) else {}
        mageml = tool.get('mageml') if isinstance(tool.get('mageml'), dict) else {}
        settings = mageml.get('worker') if isinstance(mageml.get('worker'), dict) else {}
        label = settings.get('label')
        description = settings.get('description')
        try:
            memory_limit = parse_bytes(settings.get('memory'))
        except ValueError as error:
            broken[alias] = dict(definition=relative,
                                 reason=f'{relative}/pyproject.toml: memory: {error}')
            continue
        workers[alias] = NamedWorker(
            alias=alias, definition=str(folder), python=python, digest=digest.hexdigest(),
            label=str(label).strip() or None if label else None,
            description=str(description).strip() or None if description else None,
            combine=settings.get('combine', True) is not False,
            memory_limit=memory_limit,
        )
    return workers, broken


def _worker_python(requires: Optional[str]) -> str:
    """
    The Python a worker without a .python-version runs on: MageML's when its
    requires-python allows it, else the closest one it allows (the lowest above MageML's,
    or the highest below). Without this, uv sync gave a worker with requires-python >= 3.13
    the newest Python it had while the worker said MageML's.
    """
    own = f'{sys.version_info.major}.{sys.version_info.minor}'
    if not requires:
        return own
    from packaging.specifiers import InvalidSpecifier, SpecifierSet

    try:
        allowed = SpecifierSet(requires)
    except InvalidSpecifier:
        return own
    minors = [m for m in range(8, 30)
              if allowed.contains(f'3.{m}.0') or allowed.contains(f'3.{m}.99')]
    if sys.version_info.minor in minors or not minors:
        return own
    above = [m for m in minors if m > sys.version_info.minor]
    return f'3.{min(above) if above else max(minors)}'


def environment_bytes(pyproject: bytes) -> bytes:
    """A worker's pyproject.toml without its [tool.mageml...] tables, which name and
    describe it for people: changing them does not rebuild the environment. Unchanged for
    a file without them."""
    lines = pyproject.splitlines(keepends=True)
    kept, skipping = [], False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith(b'['):
            skipping = stripped.startswith(b'[tool.mageml')
            if skipping:
                # The blank lines that set the table apart go with it.
                while kept and not kept[-1].strip():
                    kept.pop()
        if not skipping:
            kept.append(line)
    return b''.join(kept)


def worker_selection(block) -> Optional[str]:
    """
    The worker a Python block selects: its configuration's python_worker, else its
    pipeline's environment worker. 'mage' for MageML's own Python; None when nothing is
    selected.
    """
    selected = (block.configuration or {}).get('python_worker')
    if isinstance(selected, dict):
        selected = 'mage' if selected.get('kind') == 'builtin' else selected.get('alias')
    if not selected:
        config = getattr(getattr(block, 'pipeline', None), 'environment', None)
        if isinstance(config, dict):
            selected = config.get('worker')
    if not selected:
        return None
    alias = normalized_alias(selected)
    if alias in BUILTIN_WORKERS:
        return 'mage'
    repo_path = getattr(block, 'repo_path', None) or os.getcwd()
    return _folder_alias(repo_path, alias)


def _folder_alias(repo_path: str, alias: str) -> str:
    """
    The worker a selection names. Workers were named by their [project].name before their
    folder: a block that selects a worker by its project name selects that worker.
    """
    import tomllib

    root = Path(repo_path) / WORKERS_DIR
    if not root.is_dir():
        return alias
    folders = {
        normalized_alias(p.name): p for p in _worker_folders(root)
    }
    if alias in folders:
        return alias
    for folder_alias, folder in folders.items():
        try:
            project = tomllib.loads((folder / 'pyproject.toml').read_text(encoding='utf-8')).get(
                'project'
            )
        except (OSError, tomllib.TOMLDecodeError):
            continue
        if normalized_alias((project or {}).get('name') or '') == alias:
            return folder_alias
    return alias


def _may_be_skipped(block) -> bool:
    """Whether a condition, on the block or before it, can leave it out of a run."""
    seen, waiting = set(), [block]
    while waiting:
        current = waiting.pop()
        if current.uuid in seen:
            continue
        seen.add(current.uuid)
        if current.conditional_blocks:
            return True
        waiting += current.upstream_blocks
    return False


def check_workers(pipeline) -> Tuple[List[NamedWorker], List[str]]:
    """
    Whether every block of a run finds its Python worker, asked before the first block: the
    run stopped at the block that needed one, after the heavy blocks before it (F-43). The
    workers to prepare, and what is wrong with the others.

    Blocks that a condition may skip, and those that run on another machine (Kubernetes, Ray),
    are not checked here: they look for their worker when they start.
    """
    from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
    from mage_ai.data_preparation.models.constants import BlockLanguage, ExecutorType

    from .base import SUPPORTED_BLOCK_TYPES

    here = (ExecutorType.LOCAL_PYTHON, ExecutorType.LOCAL_PYTHON_FORCE)
    if ExecutorFactory.get_pipeline_executor_type(pipeline) not in here:
        return [], []
    unprepared, problems = {}, []
    for block in pipeline.blocks_by_uuid.values():
        if block.language != BlockLanguage.PYTHON or \
                str(getattr(block.type, 'value', block.type)) not in SUPPORTED_BLOCK_TYPES:
            continue
        if worker_selection(block) in (None, 'mage') or _may_be_skipped(block):
            continue
        if ExecutorFactory.get_block_executor_type(pipeline, block) not in here:
            continue
        try:
            worker = _selected_worker(block)
        except PipelineEnvironmentError as error:
            problems.append(str(error))
            continue
        if worker is not None and not worker.prepared:
            unprepared[worker.alias] = worker
    return list(unprepared.values()), problems


def not_prepared(alias: str) -> str:
    return (f'Python worker "{alias}" is not prepared for its current pyproject.toml and '
            f'uv.lock. Run "mage workers prepare {alias}" in the project.')


def block_worker(block) -> Optional[NamedWorker]:
    """The prepared worker the block runs in; None for MageML's own Python."""
    worker = _selected_worker(block)
    if worker is not None and not worker.prepared:
        raise PipelineEnvironmentError(not_prepared(worker.alias))
    return worker


def _selected_worker(block) -> Optional[NamedWorker]:
    alias = worker_selection(block)
    if alias is None or alias == 'mage':
        return None
    repo_path = getattr(block, 'repo_path', None) or os.getcwd()
    workers, broken = _scan_workers(repo_path)
    worker = workers.get(alias)
    if worker is None and alias in broken:
        raise PipelineEnvironmentError(
            f'Block {block.uuid} selects Python worker "{alias}", which cannot be used: '
            f'{broken[alias]["reason"]} Fix it on the Workers page or in the file.'
        )
    if worker is None:
        known = ', '.join(sorted(workers)) or f'none (add one in {WORKERS_DIR}/<name>/)'
        raise PipelineEnvironmentError(
            f'Block {block.uuid} selects Python worker "{alias}", which does not exist. '
            f'Workers in this project: {known}.'
        )
    return worker
