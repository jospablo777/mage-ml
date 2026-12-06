"""
Changing workers: new ones from templates, assigning blocks, and combining workers that can
share one environment.
"""
import json
import re
import subprocess
import sys
import threading
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .base import (
    BUILTIN_WORKERS,
    MARKER,
    SUPPORTED_BLOCK_TYPES,
    WORKERS_DIR,
    PipelineEnvironmentError,
    _uv,
    _uv_version,
    logger,
    normalized_alias,
    plain,
    uv_env,
)
from .prepares import prepare_job
from .workers import named_workers, worker_selection


def describe_workers(repo_path: str) -> List[Dict]:
    """Each worker as the Settings page shows it."""
    import tomllib

    described = []
    for alias, worker in named_workers(repo_path).items():
        folder = Path(worker.definition)
        project = (
            tomllib.loads((folder / 'pyproject.toml').read_text(encoding='utf-8')).get('project')
            or {}
        )
        entry = dict(
            name=alias,
            label=worker.display_name,
            description=worker.description,
            combine=worker.combine,
            definition=worker.relative_definition(),
            python=worker.python,
            dependencies=list(project.get('dependencies') or []),
            locked=(folder / 'uv.lock').is_file(),
            prepared=worker.prepared,
            digest=worker.digest[:12],
            packages=[],
        )
        marker = worker.directory / MARKER
        if marker.is_file():
            entry['packages'] = json.loads(marker.read_text(encoding='utf-8')).get('packages') or []
        job = prepare_job(repo_path, alias)
        if job:
            entry['job'] = job
        described.append(entry)
    return described


# Starting points for a new Python worker: a name for people, what it is for, and the
# packages it starts with. Tables cross between workers as Arrow, so each has pyarrow.
WORKER_TEMPLATES = {
    # No label: each worker from it is shown by its name, not all as "Python worker".
    'empty': dict(
        label=None, description='Your own packages', dependencies=['pyarrow'],
    ),
    'feast': dict(
        label='Feast worker',
        description='Feature retrieval with Feast, which needs pandas 2',
        dependencies=['feast>=0.50', 'pandas>=2.2,<3', 'pyarrow'],
    ),
    'mlflow': dict(
        label='MLflow worker',
        description='Models from an MLflow registry',
        dependencies=['mlflow-skinny>=3', 'pandas', 'pyarrow'],
    ),
    'ml-inference': dict(
        label='ML inference worker',
        description='Scoring with scikit-learn and ONNX Runtime models',
        dependencies=['scikit-learn', 'onnxruntime', 'joblib', 'pandas', 'pyarrow'],
    ),
    'polars': dict(
        label='Polars worker', description='Data work with Polars',
        dependencies=['polars', 'pyarrow'],
    ),
}


def new_worker(
    repo_path: str,
    name: str,
    template: str = 'empty',
    label: Optional[str] = None,
    description: Optional[str] = None,
) -> Path:
    """Writes python_workers/<name>/pyproject.toml from a template; returns its folder. The
    lock and the environment come after (start_prepare with lock=True, or uv lock)."""
    import re

    alias = normalized_alias(name or '')
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]*', alias):
        raise PipelineEnvironmentError(
            f'"{name}" cannot name a Python worker: use letters, digits and "-".'
        )
    if template not in WORKER_TEMPLATES:
        raise PipelineEnvironmentError(
            f'There is no worker template {template}; templates: '
            f'{", ".join(WORKER_TEMPLATES)}.'
        )
    if alias in named_workers(repo_path) or alias in BUILTIN_WORKERS:
        raise PipelineEnvironmentError(f'A Python worker named {alias} exists already.')
    chosen = WORKER_TEMPLATES[template]
    folder = Path(repo_path) / WORKERS_DIR / alias
    folder.mkdir(parents=True, exist_ok=False)
    dependencies = ', '.join(json.dumps(d) for d in chosen['dependencies'])
    (folder / 'pyproject.toml').write_text(
        '[project]\n'
        # Not the alias alone: a worker named "feast" would be a project "feast" that
        # depends on feast (_check_project_name).
        f'name = "mageml-worker-{alias}"\n'
        'version = "0"\n'
        f'requires-python = ">={sys.version_info.major}.{sys.version_info.minor}"\n'
        f'dependencies = [{dependencies}]\n'
        '\n'
        '[tool.mageml.worker]\n'
        + (f'label = {json.dumps(label or chosen["label"])}\n'
           if label or chosen['label'] else '')
        + f'description = {json.dumps(description or chosen["description"])}\n', encoding='utf-8'
    )
    return folder


def assign_worker(pipeline, block_uuids: List[str], alias: Optional[str]) -> List[str]:
    """Sets the Python worker of the pipeline's blocks: a worker's alias, 'mage' for
    MageML's own Python, or None for the pipeline's. Every block is checked before any
    changes. Returns the blocks whose worker changed."""
    if alias not in (None, *BUILTIN_WORKERS):
        workers = named_workers(pipeline.repo_path)
        alias = normalized_alias(alias)
        if alias not in workers:
            raise PipelineEnvironmentError(
                f'There is no Python worker {alias}; workers: {", ".join(workers) or "none"}.'
            )
    elif alias in BUILTIN_WORKERS:
        alias = 'mage'
    blocks = []
    for uuid in block_uuids:
        block = pipeline.get_block(uuid)
        if block is None:
            raise PipelineEnvironmentError(f'Pipeline {pipeline.uuid} has no block {uuid}.')
        language = str(getattr(block.language, 'value', block.language))
        block_type = str(getattr(block.type, 'value', block.type))
        if language != 'python' or block_type not in SUPPORTED_BLOCK_TYPES:
            raise PipelineEnvironmentError(
                f'{uuid} is a {language} {block_type} block; Python workers run Python data '
                'loaders, transformers, data exporters and custom blocks.'
            )
        blocks.append(block)
    changed = []
    for block in blocks:
        configuration = dict(block.configuration or {})
        if configuration.get('python_worker') == alias or \
                (alias is None and 'python_worker' not in configuration):
            continue
        if alias is None:
            configuration.pop('python_worker', None)
        else:
            configuration['python_worker'] = alias
        block.update(dict(configuration=configuration))
        changed.append(block.uuid)
    return changed


# Answers of combine_check by the workers' identities: a resolution takes seconds and the
# answer holds as long as the locks do.
_combine_cache: Dict[Tuple, Dict] = {}
_combine_lock = threading.Lock()


def combine_check(repo_path: str, aliases: List[str]) -> Dict:
    """
    Whether the Python workers can run as one environment (WORKERS_V2.md, merging):

    - same: their packages resolve together at the versions their locks hold;
    - changes: they resolve together if some packages change version (changes, per worker);
    - conflict: they do not (reason, uv's explanation in a line);
    - kept_apart: a worker says combine = false;
    - unchecked: uv could not reach the package index (reason).

    Sizes are what each lock installs on Linux x86-64, and what the workers install together
    when their versions are the same.
    """
    import tempfile
    import tomllib

    import column_atlas_native

    workers = named_workers(repo_path)
    chosen = []
    for alias in dict.fromkeys(normalized_alias(a) for a in aliases):
        worker = workers.get(alias)
        if worker is None:
            raise PipelineEnvironmentError(f'There is no Python worker {alias}.')
        if not (Path(worker.definition) / 'uv.lock').is_file():
            raise PipelineEnvironmentError(
                f'Python worker {alias} has no uv.lock: run uv lock in '
                f'{worker.relative_definition()}.'
            )
        chosen.append(worker)
    if len(chosen) < 2:
        raise PipelineEnvironmentError('Name two Python workers or more to combine.')
    key = tuple(sorted((w.alias, w.digest, w.python) for w in chosen)) + (_uv_version(),)
    with _combine_lock:
        if key in _combine_cache:
            return dict(_combine_cache[key])

    names = {w.alias: w.display_name for w in chosen}
    locks = {w.alias: (Path(w.definition) / 'uv.lock').read_text(encoding='utf-8') for w in chosen}
    sizes = {
        alias: json.loads(column_atlas_native.worker_lock_size(text, 'linux-x86_64',
                                                               chosen[0].python))['bytes']
        for alias, (text) in locks.items()
        for w in [next(x for x in chosen if x.alias == alias)]
    }
    result = dict(workers=[w.alias for w in chosen], names=names, sizes=sizes)
    kept = [w for w in chosen if not w.combine]
    if kept:
        result.update(state='kept_apart', reason=(
            f'{", ".join(w.display_name for w in kept)} '
            f'{"says" if len(kept) == 1 else "say"} combine = false.'
        ))
    elif len({w.python for w in chosen}) > 1:
        result.update(state='conflict', reason='They use different Python versions: ' + ', '.join(
            f'{w.display_name} {w.python}' for w in chosen) + '.')
    else:
        uv = _uv()
        with tempfile.TemporaryDirectory(prefix='mage_combine_') as directory:
            folder = Path(directory)
            # uv runs in the scratch folder: the server's working directory and its
            # pyproject.toml settings do not change the answer.
            def run(command: List[str], timeout: int):
                try:
                    return subprocess.run(command, capture_output=True, cwd=folder, text=True,
                                          env=uv_env(), timeout=timeout)
                except subprocess.TimeoutExpired:
                    # Answered as unchecked (_offline), never raised into an export.
                    return subprocess.CompletedProcess(
                        command, 124, '', f'uv timed out after {timeout} s')

            requirements, constraints, failed = [], [], None
            for worker in chosen:
                project = (
                    tomllib.loads(
                        (Path(worker.definition) / 'pyproject.toml').read_text(encoding='utf-8')
                    ).get('project')
                    or {}
                )
                requirements += project.get('dependencies') or []
                exported = run(
                    [uv, 'export', '--frozen', '--no-hashes', '--no-emit-project', '--quiet',
                     '--project', worker.definition],
                    timeout=120,
                )
                if exported.returncode != 0:
                    # Without its versions, a check would say "same" for any lock.
                    failed = (worker, exported.stderr)
                    break
                path = folder / f'{worker.alias}.txt'
                path.write_text(exported.stdout, encoding='utf-8')
                constraints += ['-c', str(path)]
            if failed:
                worker, stderr = failed
                lines = [line for line in stderr.strip().splitlines() if line.strip()]
                result.update(state='unchecked', reason=(
                    f'uv could not read the uv.lock of {worker.display_name}: '
                    f'{lines[-1] if lines else "no message"}'))
            else:
                (folder / 'combined.in').write_text(
                    '\n'.join(dict.fromkeys(requirements)) + '\n', encoding='utf-8'
                )
                compile_ = [uv, 'pip', 'compile', '--quiet', '--universal', '--python-version',
                            chosen[0].python, str(folder / 'combined.in'), '-o',
                            str(folder / 'combined.txt')]
                pinned = run(compile_ + constraints, timeout=300)
                if pinned.returncode == 0:
                    # The exact versions, which one environment for them all installs
                    # (an exported service builds it, export._merge_extra_workers).
                    result.update(state='same', changes={},
                                  resolved=(folder / 'combined.txt').read_text(encoding='utf-8'))
                else:
                    logger.info('Python workers %s do not resolve at their locked versions: %s',
                                ', '.join(w.alias for w in chosen), pinned.stderr.strip())
                    free = run(compile_, timeout=300)
                    if free.returncode == 0:
                        resolved = (folder / 'combined.txt').read_text(encoding='utf-8')
                        changes = {
                            alias: json.loads(
                                column_atlas_native.worker_lock_changes(text, resolved))
                            for alias, text in locks.items()
                        }
                        # No lock's version moves: the versions are the same.
                        result.update(
                            state='changes' if any(changes.values()) else 'same',
                            changes=changes,
                        )
                        if result['state'] == 'same':
                            result['resolved'] = resolved
                    elif _offline(free.stderr):
                        result.update(state='unchecked', reason=(
                            'uv could not reach the package index to check them.'))
                    else:
                        result.update(state='conflict', reason=_resolver_reason(free.stderr))
    if result['state'] == 'same':
        combined = json.loads(column_atlas_native.worker_locks_size(
            list(locks.values()), 'linux-x86_64', chosen[0].python))['bytes']
        result.update(combined_size=combined, saved_bytes=max(0, sum(sizes.values()) - combined))
    if result['state'] != 'unchecked':
        with _combine_lock:
            _combine_cache[key] = dict(result)
    return result


def combine_into(
    pipeline, aliases: List[str], name: str, label: Optional[str] = None,
) -> Tuple[Path, List[str]]:
    """
    Combines Python workers for a pipeline in MageML: a new worker with the union of their
    dependencies (python_workers/<name>/, its label naming them), and the pipeline's blocks
    that selected one of them moved to it. The old workers stay. Lock and prepare it with
    start_prepare(..., lock=True). Returns its folder and the blocks moved.
    """
    import tomllib

    workers = named_workers(pipeline.repo_path)
    chosen = [workers[normalized_alias(a)] for a in aliases if normalized_alias(a) in workers]
    if len(chosen) < 2:
        raise PipelineEnvironmentError('Name two Python workers or more to combine.')
    dependencies = []
    for worker in chosen:
        project = (
            tomllib.loads(
                (Path(worker.definition) / 'pyproject.toml').read_text(encoding='utf-8')
            ).get('project')
            or {}
        )
        dependencies += project.get('dependencies') or []
    folder = new_worker(
        pipeline.repo_path, name, 'empty',
        label=label or ' + '.join(w.display_name for w in chosen),
        description=f'Combines {", ".join(w.alias for w in chosen)}',
    )
    pyproject = folder / 'pyproject.toml'
    text = pyproject.read_text(encoding='utf-8')
    listed = ', '.join(json.dumps(d) for d in dict.fromkeys(dependencies + ['pyarrow']))
    pyproject.write_text(re.sub(r'dependencies = \[.*?\]', f'dependencies = [{listed}]', text,
                                count=1), encoding='utf-8')
    combined = {w.alias for w in chosen}
    alias = normalized_alias(name)
    # Blocks that name one of them; blocks that inherit the pipeline's worker follow it.
    moving = [
        uuid for uuid, block in pipeline.blocks_by_uuid.items()
        if normalized_alias((block.configuration or {}).get('python_worker') or '') in combined
    ]
    moved = assign_worker(pipeline, moving, alias) if moving else []
    environment = getattr(pipeline, 'environment', None)
    if isinstance(environment, dict) and \
            normalized_alias(environment.get('worker') or '') in combined:
        pipeline.environment = dict(environment, worker=alias)
        pipeline.save()
        moved += [
            uuid for uuid, block in pipeline.blocks_by_uuid.items()
            if uuid not in moved and worker_selection(block) == alias
        ]
    return folder, moved


def _offline(stderr: str) -> bool:
    text = plain(stderr).lower()
    return any(s in text for s in ('failed to fetch', 'error sending request', 'dns error',
                                   'network is unreachable', 'offline', 'timed out'))


def _resolver_reason(stderr: str) -> str:
    """uv's explanation of a conflict, in one line: its first 'Because ...' sentence."""
    lines = [line.strip(' │╰─▶×') for line in plain(stderr).splitlines()]
    text = ' '.join(line for line in lines if line)
    start = text.find('Because')
    reason = text[start:] if start >= 0 else text
    end = reason.find('unsatisfiable')
    return (reason[:end + len('unsatisfiable')] + '.') if end >= 0 else reason[:400]
