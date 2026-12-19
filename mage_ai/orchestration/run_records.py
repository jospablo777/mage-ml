"""
Run records: what each pipeline run ran with, so two runs can be compared and a run can be
reproduced.

When a pipeline run starts, the scheduler records a manifest:

- code: the SHA-256 of every source file the run can read: the pipeline's folder, its
  block files, and the project's shared code and settings (Python, SQL, R and Rust files,
  YAML, TOML, lock files). The files themselves are saved once per distinct set, so a
  run's exact code can be restored later.
- environment: Python, Mage and every installed package with its version, the platform,
  the pipeline environment (data_preparation/environments.py) when it has one, and the
  Python worker each block selects, with the packages it was prepared with.
- variables: a digest and the names of the run's variables (the values stay in the
  database, with the run).
- git: the commit, branch and whether the project had uncommitted changes.

Each completed block run records the SHA-256 and size of its stored outputs
(block_run.metrics['outputs']).

Records live with the pipeline variables:

    <variables dir>/.run_records/runs/<pipeline uuid>/<run id>/<n>.json   manifests
    <variables dir>/.run_records/code/<digest>.json                      a code set's files
    <variables dir>/.run_records/blobs/<2 hex>/<sha256>.json             one file's content
    <variables dir>/.run_records/environments/<digest>.json              packages

A run started again (a retry of the whole run) gets a new manifest, numbered after the
first, so a retry that ran other code shows it.
"""
import base64
import hashlib
import importlib.metadata
import json
import logging
import os
import platform
import shutil
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

RECORDS_FOLDER = '.run_records'
METRIC = 'run_record'
# 2: the code set's digest and file count stand for the file list when the set is saved.
MANIFEST_VERSION = 2
CODE_SUFFIXES = {
    '.py', '.sql', '.r', '.rs', '.yaml', '.yml', '.toml', '.lock', '.txt', '.cfg', '.ini',
    '.jinja', '.json', '.md', '.ipynb',
}
SKIPPED_FOLDERS = {
    '__pycache__', 'node_modules', 'venv', 'target', 'mage_data', 'site-packages', 'dist',
    'build', 'pipelines',
}
# Catalogs at the project's root that no run reads: registering a dataset or a data product
# changes no pipeline's code, and must not make every partition stale.
SKIPPED_FILES = {'datasets.yaml', 'global_data_products.yaml'}
# Files that hold credentials, at any depth: kept with each run they put the passwords in
# the data folder in clear, a rotated one too, and in comparisons of runs (Linux campaign,
# L-170). Not code: a restored copy gets the project's own (restore_code).
CREDENTIAL_FILES = {'io_config.yaml', 'io_config.yml', 'profiles.yml', 'profiles.yaml',
                    'secrets.toml'}
MAX_FILE_BYTES = 1024 * 1024
MAX_FILES = 5000
MAX_TOTAL_BYTES = 64 * 1024 * 1024
# Files of a stored output Mage derives from its data; the data files identify it.
DERIVED_OUTPUT_FILES = {
    'sample_data.parquet', 'sample_data.json', 'statistics.json', 'insights.json',
    'suggestions.json', 'metadata.json', 'resource_usage.json',
}
_ENVIRONMENT_TTL_SECONDS = 60
# Variables Mage sets on every run to place its outputs; never the run's inputs.
STORAGE_VARIABLES = {'execution_partition'}

_environment_cache: Dict[str, Any] = {}
logger = logging.getLogger(__name__)
_environment_lock = threading.Lock()


class RunRecordError(Exception):
    pass


def enabled() -> bool:
    return os.getenv('MAGE_RUN_RECORDS', '1').lower() not in ('0', 'false', 'off')


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), default=str).encode()


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


# Each run start hashed every source file of the project again: on 1,000 block files, 100
# ms a run, and a scheduler starting 200 runs stalled for 20 s (I-610). A file's digest is
# kept until its modification time or size changes, as git decides a file changed.
_digests: Dict[str, Tuple[int, int, str]] = {}
_digests_lock = threading.Lock()


def _file_digest(path: str) -> str:
    from mage_ai.shared.yaml import unchanged_since

    stat = os.stat(path)
    with _digests_lock:
        kept = _digests.get(path)
    if unchanged_since(stat, kept):
        return kept[2]
    with open(path, 'rb') as file:
        digest = hashlib.file_digest(file, 'sha256').hexdigest()
    with _digests_lock:
        _digests[path] = (stat.st_mtime_ns, stat.st_size, digest)
    return digest


# ---- code -------------------------------------------------------------------------


def _pipeline_files(pipeline) -> Iterable[str]:
    for root, folders, files in os.walk(os.path.realpath(pipeline.dir_path)):
        folders[:] = [f for f in folders if not f.startswith('.') and f != '__pycache__']
        for name in files:
            yield os.path.join(root, name)
    blocks = list((pipeline.blocks_by_uuid or {}).values())
    for attribute in ('callbacks_by_uuid', 'conditionals_by_uuid', 'widgets_by_uuid'):
        blocks += list((getattr(pipeline, attribute, None) or {}).values())
    for block in blocks:
        path = getattr(block, 'file_path', None)
        if path and os.path.isfile(path):
            yield os.path.realpath(path)


def _project_files(repo_path: str) -> Iterable[str]:
    for root, folders, files in os.walk(repo_path):
        folders[:] = [
            f for f in folders if not f.startswith('.') and f not in SKIPPED_FOLDERS
        ]
        for name in files:
            if root == repo_path and name in SKIPPED_FILES:
                continue
            if name in CREDENTIAL_FILES:
                continue
            if os.path.splitext(name)[1].lower() in CODE_SUFFIXES:
                yield os.path.join(root, name)


def _project_files_once(repo_path: str) -> List[str]:
    # One walk of the project per scheduler pass (read_cache.one_pass), not one per run:
    # 200 runs started in a pass walked 1,070 files each, 1.5 s (SCHEDULER_RUST.md 7a).
    from mage_ai.shared import read_cache

    return read_cache.cached(
        ('run_records.project_files', repo_path), lambda: list(_project_files(repo_path)),
    )


def _resolve(path: str) -> Optional[Tuple[str, int]]:
    """The file's real path and size; None when it is gone."""
    # Folders are walked from their real paths (os.walk does not enter linked ones) and
    # block files come resolved, so only a linked file needs resolving; real paths are
    # normalized, so being in the project is starting with its folder.
    try:
        real = os.path.realpath(path) if os.path.islink(path) else path
        return real, os.path.getsize(real)
    except OSError:
        return None


def source_files(pipeline) -> Tuple[Dict[str, str], bool]:
    """{path relative to the project: absolute path}, and whether the caps cut it short."""
    repo_path = os.path.realpath(pipeline.repo_path)
    prefix = repo_path.rstrip(os.sep) + os.sep
    found: Dict[str, str] = {}
    total = 0
    truncated = False
    from mage_ai.shared import read_cache

    for path in list(_pipeline_files(pipeline)) + _project_files_once(repo_path):
        # Resolved and sized once per scheduler pass: the project's files are the same for
        # every run a pass starts.
        resolved = read_cache.cached(('run_records.resolved', path), lambda p=path: _resolve(p))
        if resolved is None:
            continue
        real, size = resolved
        if not real.startswith(prefix):
            continue
        relative = real[len(prefix):]
        if relative in found:
            continue
        if size > MAX_FILE_BYTES or len(found) >= MAX_FILES or total + size > MAX_TOTAL_BYTES:
            truncated = True
            continue
        found[relative] = real
        total += size
    return dict(sorted(found.items())), truncated


def _entry(content: bytes) -> Dict[str, str]:
    try:
        return dict(encoding='utf-8', content=content.decode('utf-8'))
    except UnicodeDecodeError:
        return dict(encoding='base64', content=base64.b64encode(content).decode())


def _snapshot(files: Dict[str, str]) -> Dict[str, Dict[str, str]]:
    snapshot = {}
    for relative, path in files.items():
        with open(path, 'rb') as file:
            snapshot[relative] = _entry(file.read())
    return snapshot


# Code is stored by file (format 2): each file's content once, by its SHA-256, and a code
# set as {path: sha256}. Stored whole per set (format 1), every pipeline kept its own copy
# of the project's shared files, and a change to one of them made a new copy for every
# pipeline (200 pipelines: 200 copies, 3.5 s of a scheduler pass; SCHEDULER_RUST.md 7b).
CODE_FORMAT = 2
BLOBS_FOLDER = 'blobs'
# Blobs this process wrote or found, by records folder: a pass of unchanged code then
# checks no file. A blob deleted by hand while the process runs is not written again;
# restoring that run then names the missing file.
_known_blobs: Dict[str, set] = {}
_known_blobs_lock = threading.Lock()


def _known_key(root: str) -> str:
    """The cache of contents known to exist, per records folder and prune generation: a
    prune may remove contents this process saw (I-1094)."""
    return f'{os.path.realpath(root)}|{_generation(root)}'


def _blob_path(root: str, digest: str) -> str:
    return os.path.join(root, BLOBS_FOLDER, digest[:2], f'{digest}.json')


def _save_code(pipeline, root: str, digest: str, code: Dict[str, str],
               files: Dict[str, str]) -> None:
    """
    The code set `digest` ({path: sha256} in `code`) with each file's content stored
    once. Blobs first, the set's file last, so a set that exists has all its files. A
    file that changed or was deleted since it was hashed is not stored under the old digest:
    the set is then not saved, as a set over the caps is not.
    """
    storage = _storage(pipeline)
    set_path = os.path.join(root, 'code', f'{digest}.json')
    if storage.path_exists(set_path):
        return
    with _known_blobs_lock:
        known = _known_blobs.setdefault(_known_key(root), set())
    for relative, file_digest in code.items():
        if file_digest in known:
            continue
        blob = _blob_path(root, file_digest)
        if not storage.path_exists(blob):
            try:
                with open(files[relative], 'rb') as file:
                    content = file.read()
            except FileNotFoundError:
                return
            if hashlib.sha256(content).hexdigest() != file_digest:
                return
            storage.write_json_file(blob, _entry(content))
        with _known_blobs_lock:
            known.add(file_digest)
    storage.makedirs(os.path.dirname(set_path), exist_ok=True)
    storage.write_json_file(set_path, dict(format=CODE_FORMAT, files=code))


# Written in a records folder once the copies of credential files that records made before
# 0.9.3 kept are removed (remove_kept_credentials).
CREDENTIALS_REMOVED = 'credentials-removed.json'
# The cleanup of each records folder this process started: one per folder.
_credential_cleanups: Dict[str, threading.Thread] = {}
_credential_cleanups_lock = threading.Lock()


def _is_credential(relative: str) -> bool:
    return os.path.basename(relative) in CREDENTIAL_FILES


def remove_kept_credentials(pipeline) -> int:
    """
    Removes the copies of credential files (CREDENTIAL_FILES) that records made before 0.9.3
    kept, with their passwords in clear: the blobs only such files use, and their entries in
    code sets stored whole. A restore writes the project's own files (restore_code). Returns
    how many copies went. A blob another file has the same content as stays.
    """
    root = _root(pipeline)
    storage = _storage(pipeline)
    code_dir = os.path.join(root, 'code')
    credential_digests, other_digests = set(), set()
    removed = 0
    names = storage.listdir(code_dir) if storage.path_exists(code_dir) else []
    for name in sorted(names):
        if not name.endswith('.json'):
            continue
        path = os.path.join(code_dir, name)
        stored = storage.read_json_file(path)
        if not isinstance(stored, dict):
            continue
        if stored.get('format') == CODE_FORMAT:
            for relative, digest in (stored.get('files') or {}).items():
                (credential_digests if _is_credential(relative) else other_digests).add(digest)
            continue
        kept = {r: e for r, e in stored.items() if not _is_credential(r)}
        if len(kept) != len(stored):
            storage.write_json_file(path, kept)
            removed += len(stored) - len(kept)
    only_credentials = credential_digests - other_digests
    for digest in sorted(only_credentials):
        blob = _blob_path(root, digest)
        if storage.path_exists(blob):
            storage.remove(blob)
            removed += 1
    with _known_blobs_lock:
        _known_blobs.get(_known_key(root), set()).difference_update(only_credentials)
    storage.makedirs(root, exist_ok=True)
    storage.write_json_file(
        os.path.join(root, CREDENTIALS_REMOVED),
        dict(removed=removed, at=datetime.now(timezone.utc).isoformat(timespec='seconds')),
    )
    return removed


def _remove_kept_credentials_soon(pipeline) -> None:
    """remove_kept_credentials once per records folder, beside the run that started it."""
    root = _root(pipeline)
    key = os.path.realpath(root)
    with _credential_cleanups_lock:
        if key in _credential_cleanups:
            return

        def clean():
            try:
                if not _storage(pipeline).path_exists(os.path.join(root, CREDENTIALS_REMOVED)):
                    remove_kept_credentials(pipeline)
            except Exception as error:
                print(f'[run records] Removing old copies of credential files failed: {error}')

        thread = threading.Thread(target=clean, name='mage-run-records-credentials',
                                  daemon=True)
        _credential_cleanups[key] = thread
    thread.start()


def _content(entry: Dict[str, str]) -> bytes:
    if entry.get('encoding') == 'base64':
        return base64.b64decode(entry['content'])
    return entry['content'].encode('utf-8')


# ---- environment ------------------------------------------------------------------


def _packages() -> Dict[str, str]:
    packages = {}
    for distribution in importlib.metadata.distributions():
        name = (distribution.metadata['Name'] or '').lower().replace('_', '-')
        if name:
            packages[name] = distribution.version
    return dict(sorted(packages.items()))


def _mage_version() -> str:
    for name in ('mage-ml', 'mage-ai'):
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            continue
    return 'unknown'


def environment(pipeline=None) -> Dict[str, Any]:
    """The interpreter, packages and platform this process runs blocks with."""
    with _environment_lock:
        cached = _environment_cache.get('value')
        if cached is None or time.monotonic() - _environment_cache['at'] > \
                _ENVIRONMENT_TTL_SECONDS:
            cached = dict(
                python=platform.python_version(),
                implementation=platform.python_implementation(),
                platform=f'{sys.platform}-{platform.machine()}',
                mage=_mage_version(),
                packages=_packages(),
            )
            _environment_cache.update(value=cached, at=time.monotonic())
    document = dict(cached)
    if pipeline is not None and getattr(pipeline, 'environment', None):
        document['pipeline_environment'] = _pipeline_environment(pipeline)
    if pipeline is not None:
        workers = _python_workers(pipeline)
        if workers:
            document['python_workers'] = workers
    return document


def _python_workers(pipeline) -> Dict[str, Any]:
    """Per block that selects a Python worker: the worker as the run finds it."""
    from mage_ai.data_preparation import environments

    selections = {}
    for block in (getattr(pipeline, 'blocks_by_uuid', None) or {}).values():
        if str(getattr(block.language, 'value', block.language)) != 'python':
            continue
        alias = environments.worker_selection(block)
        if alias not in (None, 'mage'):
            selections[block.uuid] = alias
    if not selections:
        return {}
    try:
        workers = environments.named_workers(pipeline.repo_path)
    except environments.PipelineEnvironmentError as error:
        return {uuid: dict(worker=alias, error=str(error)) for uuid, alias in selections.items()}
    described = {}
    for uuid, alias in selections.items():
        worker = workers.get(alias)
        if worker is None:
            described[uuid] = dict(worker=alias, error='no such worker')
            continue
        entry = dict(
            worker=alias,
            definition=worker.relative_definition(),
            digest=worker.digest,
            identity=worker.identity,
            python=worker.python,
            prepared=worker.prepared,
        )
        marker = worker.directory / environments.MARKER
        if marker.is_file():
            entry['packages'] = json.loads(marker.read_text(encoding='utf-8')).get('packages') or []
        described[uuid] = entry
    return described


def _pipeline_environment(pipeline) -> Dict[str, Any]:
    from mage_ai.data_preparation import environments

    try:
        env = environments.pipeline_environment(pipeline)
    except environments.PipelineEnvironmentError as error:
        return dict(error=str(error))
    if env is None:
        return {}
    described = dict(
        identity=env.identity,
        python=env.python,
        requirements=list(env.requirements),
        pins=list(env.pins),
    )
    marker = env.directory / environments.MARKER
    if marker.is_file():
        described['packages'] = json.loads(marker.read_text(encoding='utf-8')).get('packages') or []
    return described


# ---- git --------------------------------------------------------------------------


# The git state of each project, for a moment: a scheduler starting many runs at once ran
# git three times for each.
_GIT_TTL_SECONDS = 2
_git_cache: Dict[str, Tuple[float, Optional[Dict[str, Any]]]] = {}


def _git(repo_path: str) -> Optional[Dict[str, Any]]:
    kept = _git_cache.get(repo_path)
    if kept and time.monotonic() - kept[0] < _GIT_TTL_SECONDS:
        return kept[1]
    state = _git_state(repo_path)
    _git_cache[repo_path] = (time.monotonic(), state)
    return state


def _git_state(repo_path: str) -> Optional[Dict[str, Any]]:
    def run(*args: str) -> Optional[str]:
        try:
            result = subprocess.run(
                ['git', '-C', repo_path, *args], capture_output=True, text=True, timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        return result.stdout.strip() if result.returncode == 0 else None

    commit = run('rev-parse', 'HEAD')
    if not commit:
        return None
    status = run('status', '--porcelain', '--untracked-files=no', '--', '.')
    return dict(
        commit=commit,
        branch=run('rev-parse', '--abbrev-ref', 'HEAD'),
        dirty=bool(status),
    )


# ---- storage ----------------------------------------------------------------------


def _root(pipeline) -> str:
    return os.path.join(pipeline.variable_manager.variables_dir, RECORDS_FOLDER)


def _storage(pipeline):
    return pipeline.variable_manager.storage


def _manifest_dir(pipeline, run_id: int) -> str:
    return os.path.join(_root(pipeline), 'runs', pipeline.uuid, str(run_id))


def _write_once(pipeline, path: str, data: Any) -> None:
    """Writes data (or what a callable makes) unless the file is there."""
    storage = _storage(pipeline)
    if storage.path_exists(path):
        return
    storage.makedirs(os.path.dirname(path), exist_ok=True)
    storage.write_json_file(path, data() if callable(data) else data)


def _refresh(root: str, path: str) -> None:
    """Marks a saved record file as used now (local records; object storage keeps its own
    lifecycle). Best effort: a record folder that refuses it (read-only) never fails a run.
    A file that is not there is saved by the caller."""
    if '://' in root:
        return
    try:
        os.utime(path)
    except FileNotFoundError:
        pass
    except OSError as error:
        logger.debug('Run records: %s could not be marked as used: %s', path, error)


# How long a run waits for a prune of its records folder to end before it records without
# that guarantee (write_manifest then checks what the prune removed). A prune held the lock
# 0.98 s on 10,000 runs read cold from a local drive, 1.1 s on 50,000 in the page cache.
PRUNE_WAIT_SECONDS = 10


@contextmanager
def _no_prune(root: str):
    """No prune of a local records folder runs inside: prune holds .prune.lock exclusively,
    a run's recording shares it for the milliseconds it saves."""
    if '://' in root:
        yield
        return
    import fcntl

    try:
        os.makedirs(root, exist_ok=True)
        # Readable: on NFS, flock is a byte-range lock, and a shared one needs a file open
        # for reading (EBADF on a write-only one).
        lock = open(os.path.join(root, '.prune.lock'), 'a+b')
    except OSError as error:
        logger.debug('Run records: no prune lock in %s: %s', root, error)
        yield
        return
    try:
        deadline = time.monotonic() + PRUNE_WAIT_SECONDS
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                # A prune holds it.
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.1)
            except OSError as error:
                # A folder that takes no locks: the run records without waiting.
                logger.debug('Run records: no shared lock in %s: %s', root, error)
                break
        yield
    finally:
        lock.close()


def _resave(pipeline, prepared: Dict[str, Any]) -> None:
    """
    After a prune that ended between a run's preparation and its manifest: the code set,
    its contents and the environment the manifest names, saved again where the prune
    removed them (L-237). From the project's files, only where they still have the digests
    the manifest recorded.
    """
    root = _root(pipeline)
    storage = _storage(pipeline)
    code = prepared['code']
    if not code.get('truncated'):
        missing = [relative for relative, digest in code['files'].items()
                   if not storage.path_exists(_blob_path(root, digest))]
        set_path = os.path.join(root, 'code', f"{code['digest']}.json")
        if missing or not storage.path_exists(set_path):
            files, _ = source_files(pipeline)
            with _no_prune(root):
                for relative in missing:
                    path = files.get(relative)
                    try:
                        with open(path, 'rb') as file:
                            content = file.read()
                    except (TypeError, OSError):
                        continue
                    digest = code['files'][relative]
                    if hashlib.sha256(content).hexdigest() == digest:
                        blob = _blob_path(root, digest)
                        storage.makedirs(os.path.dirname(blob), exist_ok=True)
                        storage.write_json_file(blob, _entry(content))
                if not storage.path_exists(set_path):
                    storage.makedirs(os.path.dirname(set_path), exist_ok=True)
                    storage.write_json_file(set_path, dict(format=CODE_FORMAT,
                                                           files=code['files']))
    env_digest = prepared['environment']['digest']
    env_path = os.path.join(root, 'environments', f'{env_digest}.json')
    if not storage.path_exists(env_path):
        env = environment(pipeline)
        if _digest(env) == env_digest:
            with _no_prune(root):
                _write_once(pipeline, env_path, env)


def code_digest(pipeline) -> str:
    """The digest a run record would give the pipeline's code now, without recording."""
    files, _ = source_files(pipeline)
    return _digest({relative: _file_digest(path) for relative, path in files.items()})


def prepare(pipeline, variables: Dict[str, Any]) -> Dict[str, Any]:
    """
    The manifest of a run about to start, without its run: the code and environment are
    hashed, and their contents saved, now, so the record shows what the run started with.
    A command line run gets its pipeline run when it ends (cli_runs.py).
    """
    from mage_ai.shared import read_cache

    files, truncated = source_files(pipeline)
    # Within one scheduler pass a file is hashed (or stat'ed for its cached digest) once.
    code = {}
    for relative, path in list(files.items()):
        try:
            code[relative] = read_cache.cached(
                ('run_records.digest', path), lambda p=path: _file_digest(p))
        except FileNotFoundError:
            # Deleted between the listing and its digest (a pipeline deleted as a run
            # starts): it is not part of the code the run can read. The record failed whole.
            del files[relative]
    code_digest = _digest(code)
    env = environment(pipeline)
    env_digest = _digest(env)
    root = _root(pipeline)
    env_path = os.path.join(root, 'environments', f'{env_digest}.json')
    # A code set and an environment saved before the retention, reused by this run, start
    # their retention again, with no prune in between: a prune before this run's manifest
    # is written finds them recent and keeps the set's contents (L-237).
    with _no_prune(root):
        generation = _generation(root) if '://' not in root else ''
        if not truncated:
            _refresh(root, os.path.join(root, 'code', f'{code_digest}.json'))
            _save_code(pipeline, root, code_digest, code, files)
        _refresh(root, env_path)
        _write_once(pipeline, env_path, env)
    _remove_kept_credentials_soon(pipeline)
    return dict(
        _generation=generation,
        version=MANIFEST_VERSION,
        pipeline_uuid=pipeline.uuid,
        captured_at=datetime.now(timezone.utc).isoformat(timespec='seconds'),
        code=dict(digest=code_digest, files=code, truncated=truncated),
        environment=dict(
            digest=env_digest,
            python=env['python'],
            mage=env['mage'],
            platform=env['platform'],
            pipeline_environment=(env.get('pipeline_environment') or {}).get('identity'),
        ),
        variables=dict(digest=_digest(variables), names=sorted(variables)),
        git=_git(pipeline.repo_path),
    )


def write_manifest(pipeline, pipeline_run, prepared: Dict[str, Any]) -> Dict[str, Any]:
    """Records a prepared manifest as the next one of the run; returns it."""
    prepared = dict(prepared)
    generation = prepared.pop('_generation', None)
    manifest = dict(
        prepared,
        pipeline_run_id=pipeline_run.id,
        execution_date=(
            pipeline_run.execution_date.isoformat() if pipeline_run.execution_date else None
        ),
    )
    storage = _storage(pipeline)
    directory = _manifest_dir(pipeline, pipeline_run.id)
    storage.makedirs(directory, exist_ok=True)
    number = len([n for n in storage.listdir(directory) if n.endswith('.json')]) + 1
    storage.write_json_file(os.path.join(directory, f'{number}.json'), _stored(pipeline, manifest))
    root = _root(pipeline)
    if generation is not None and '://' not in root and _generation(root) != generation:
        # A prune ended since the run was prepared.
        _resave(pipeline, prepared)
    pipeline_run.update(metrics=dict(
        pipeline_run.metrics or {},
        **{METRIC: dict(
            manifest=number,
            code=manifest['code']['digest'],
            environment=manifest['environment']['digest'],
        )},
    ))
    prune_now_and_then(pipeline)
    return manifest


def _stored(pipeline, manifest: Dict[str, Any]) -> Dict[str, Any]:
    """
    The manifest as written: with its code set saved, the set's digest and its number of
    files stand for the file list (manifest version 2). Listing every file made each run's
    manifest 100 KB on a project of 1,070 files (SCHEDULER_RUST.md 7c). Without a saved set
    (over the caps, a file changed while it was copied) the list stays in the manifest.
    """
    code = manifest['code']
    path = os.path.join(_root(pipeline), 'code', f"{code['digest']}.json")
    if code.get('truncated') or not _storage(pipeline).path_exists(path):
        return dict(manifest, version=MANIFEST_VERSION)
    compact = {k: v for k, v in code.items() if k != 'files'}
    compact['file_count'] = len(code['files'])
    return dict(manifest, version=MANIFEST_VERSION, code=compact)


def code_files(pipeline, digest: str) -> Dict[str, str]:
    """{path: sha256} of a saved code set, stored by file or whole."""
    path = os.path.join(_root(pipeline), 'code', f'{digest}.json')
    storage = _storage(pipeline)
    if not storage.path_exists(path):
        raise RunRecordError(
            'The list of files this run read was not kept (its code set was deleted).'
        )
    stored = storage.read_json_file(path)
    if isinstance(stored, dict) and stored.get('format') == CODE_FORMAT:
        return stored['files']
    return {
        relative: hashlib.sha256(_content(entry)).hexdigest()
        for relative, entry in stored.items()
    }


def _with_files(pipeline, manifest: Dict[str, Any]) -> Dict[str, Any]:
    # Readers (compare, restore, previews, the API) get the file list either way.
    code = manifest.get('code') or {}
    if 'files' not in code and code.get('digest'):
        code['files'] = code_files(pipeline, code['digest'])
    return manifest


def capture(pipeline, pipeline_run) -> Dict[str, Any]:
    """Records the manifest of a run as it starts; returns it."""
    return write_manifest(pipeline, pipeline_run, prepare(pipeline, run_variables(pipeline_run)))


def manifests(pipeline, run_id: int) -> List[Dict[str, Any]]:
    storage = _storage(pipeline)
    directory = _manifest_dir(pipeline, run_id)
    if not storage.path_exists(directory):
        return []
    numbers = sorted(
        int(name[:-5]) for name in storage.listdir(directory)
        if name.endswith('.json') and name[:-5].isdigit()
    )
    return [
        _with_files(pipeline, storage.read_json_file(os.path.join(directory, f'{n}.json')))
        for n in numbers
    ]


def manifest(pipeline, run_id: int) -> Dict[str, Any]:
    """The latest manifest of the run."""
    found = manifests(pipeline, run_id)
    if not found:
        raise RunRecordError(
            f'Pipeline run {run_id} has no run record; runs started before run records '
            'existed have none.'
        )
    return found[-1]


def code_snapshot(pipeline, digest: str) -> Dict[str, Dict[str, str]]:
    """{path: {encoding, content}} of a code set, stored whole (format 1) or by file."""
    root = _root(pipeline)
    storage = _storage(pipeline)
    path = os.path.join(root, 'code', f'{digest}.json')
    if not storage.path_exists(path):
        raise RunRecordError(
            'The code of this run was not saved (the project had more files than run '
            'records keep, or the record was deleted).'
        )
    stored = storage.read_json_file(path)
    # Records made before 0.9.3 list credential files; a restore writes the project's own
    # (restore_code), and their copies are removed (remove_kept_credentials).
    if not (isinstance(stored, dict) and stored.get('format') == CODE_FORMAT):
        return {r: e for r, e in stored.items() if not _is_credential(r)}
    snapshot = {}
    for relative, file_digest in sorted(stored['files'].items()):
        if _is_credential(relative):
            continue
        blob = _blob_path(root, file_digest)
        if not storage.path_exists(blob):
            raise RunRecordError(
                f'The code of this run is missing {relative} (its stored copy, '
                f'{os.path.relpath(blob, root)} in the run records, was deleted).'
            )
        snapshot[relative] = storage.read_json_file(blob)
    return snapshot


def environment_document(pipeline, digest: str) -> Dict[str, Any]:
    path = os.path.join(_root(pipeline), 'environments', f'{digest}.json')
    if not _storage(pipeline).path_exists(path):
        return {}
    return _storage(pipeline).read_json_file(path)


# ---- outputs ----------------------------------------------------------------------


def output_digests(pipeline, block_uuid: str, partition: Optional[str]) -> Dict[str, Dict]:
    """SHA-256 and bytes of each stored output of a block run, from its data files."""
    from mage_ai.data_preparation.storage.local_storage import LocalStorage

    manager = pipeline.variable_manager
    if not isinstance(manager.storage, LocalStorage):
        return {}
    digests = {}
    for name in manager.get_variables_by_block(
        pipeline.uuid, block_uuid, partition=partition, output_variable_only=True,
    ):
        variable = manager.get_variable_object(
            pipeline.uuid, block_uuid, name, partition=partition,
        )
        folder = variable.variable_path
        if not os.path.isdir(folder):
            continue
        hasher = hashlib.sha256()
        size = 0
        for root, folders, files in os.walk(folder):
            folders.sort()
            for file_name in sorted(files):
                if file_name in DERIVED_OUTPUT_FILES or file_name.startswith('.'):
                    continue
                path = os.path.join(root, file_name)
                hasher.update(os.path.relpath(path, folder).encode() + b'\0')
                hasher.update(_file_digest(path).encode())
                size += os.path.getsize(path)
        digests[name] = dict(sha256=hasher.hexdigest(), bytes=size)
    return digests


class UpstreamOutputsRemoved(Exception):
    """A block's input from an upstream block run of its run was removed."""


def removed_outputs(
    pipeline, block_uuid: str, partition: Optional[str], recorded: Dict[str, Dict],
) -> List[str]:
    """
    The outputs a completed block run recorded with data (output_digests) that have no data
    file left in their folder: removed after the block completed.
    """
    from mage_ai.data_preparation.storage.local_storage import LocalStorage

    manager = pipeline.variable_manager
    if not isinstance(manager.storage, LocalStorage):
        return []
    removed = []
    for name, digest in sorted(recorded.items()):
        if not isinstance(digest, dict) or not digest.get('bytes'):
            continue
        variable = manager.get_variable_object(
            pipeline.uuid, block_uuid, name, partition=partition,
        )
        if not _has_data_file(variable.variable_path):
            removed.append(name)
    return removed


def _has_data_file(folder: str) -> bool:
    for _root, _folders, files in os.walk(folder):
        if any(
            name not in DERIVED_OUTPUT_FILES and not name.startswith('.') for name in files
        ):
            return True
    return False


# ---- comparing runs ---------------------------------------------------------------


def _changes(before: Dict[str, Any], after: Dict[str, Any]) -> Dict[str, List]:
    return dict(
        added=sorted(set(after) - set(before)),
        removed=sorted(set(before) - set(after)),
        changed=sorted(k for k in set(before) & set(after) if before[k] != after[k]),
    )


def _unified(pipeline, first: Dict, second: Dict, paths: List[str], limit: int) -> Dict:
    import difflib

    try:
        snapshots = [code_snapshot(pipeline, m['code']['digest']) for m in (first, second)]
    except RunRecordError:
        return {}
    diffs = {}
    for path in paths[:limit]:
        texts = []
        for snapshot in snapshots:
            entry = snapshot.get(path)
            if entry is None or entry.get('encoding') != 'utf-8':
                texts.append(None)
            else:
                texts.append(entry['content'].splitlines(keepends=True))
        if None in texts:
            continue
        diffs[path] = ''.join(difflib.unified_diff(
            texts[0], texts[1], fromfile=f'a/{path}', tofile=f'b/{path}', n=2,
        ))[:20000]
    return diffs


def compare(pipeline, first_run, second_run, diff_limit: int = 20) -> Dict[str, Any]:
    """What differs between two runs of the pipeline: code, packages, variables, outputs."""
    first = manifest(pipeline, first_run.id)
    second = manifest(pipeline, second_run.id)
    code = _changes(first['code']['files'], second['code']['files'])
    code['diffs'] = _unified(pipeline, first, second, code['changed'], diff_limit)

    environments = [
        environment_document(pipeline, m['environment']['digest']) for m in (first, second)
    ]
    packages = _changes(*(e.get('packages') or {} for e in environments))
    package_versions = {
        name: [environments[0]['packages'][name], environments[1]['packages'][name]]
        for name in packages['changed']
    }
    runtime = {
        key: [first['environment'].get(key), second['environment'].get(key)]
        for key in ('python', 'mage', 'platform', 'pipeline_environment')
        if first['environment'].get(key) != second['environment'].get(key)
    }

    variables = _changes(run_variables(first_run), run_variables(second_run))

    outputs = []
    block_runs = [
        {b.block_uuid: b for b in run.block_runs} for run in (first_run, second_run)
    ]
    for uuid in sorted(set(block_runs[0]) | set(block_runs[1])):
        pair = [runs.get(uuid) for runs in block_runs]
        digests = [((b.metrics or {}).get('outputs') if b else None) for b in pair]
        statuses = [str(b.status) if b else None for b in pair]
        if None in digests:
            result = 'not recorded'
        elif digests[0] == digests[1]:
            result = 'same'
        else:
            result = 'differs'
        entry = dict(block_uuid=uuid, result=result, statuses=statuses)
        tracked = [((b.metrics or {}).get('mlflow') if b else None) for b in pair]
        if any(tracked):
            from mage_ai.orchestration.experiments import metric_changes

            entry['metrics'] = metric_changes(*tracked)
        outputs.append(entry)

    return dict(
        runs=[first_run.id, second_run.id],
        code=code,
        same_code=first['code']['digest'] == second['code']['digest'],
        environment=dict(
            runtime=runtime,
            added=packages['added'],
            removed=packages['removed'],
            changed=package_versions,
        ),
        same_environment=first['environment']['digest'] == second['environment']['digest'],
        variables=variables,
        outputs=outputs,
        git=[first.get('git'), second.get('git')],
    )


def format_comparison(comparison: Dict[str, Any]) -> str:
    first, second = comparison['runs']
    lines = [f'Pipeline runs {first} and {second}:']
    code = comparison['code']
    if comparison['same_code']:
        lines.append('- Code: the same.')
    else:
        for kind in ('changed', 'added', 'removed'):
            if code[kind]:
                lines.append(f'- Code {kind}: {", ".join(code[kind])}')
    env = comparison['environment']
    if comparison['same_environment']:
        lines.append('- Environment: the same.')
    else:
        for key, (before, after) in env['runtime'].items():
            lines.append(f'- {key}: {before} -> {after}')
        for name, (before, after) in env['changed'].items():
            lines.append(f'- Package {name}: {before} -> {after}')
        if env['added']:
            lines.append(f'- Packages added: {", ".join(env["added"])}')
        if env['removed']:
            lines.append(f'- Packages removed: {", ".join(env["removed"])}')
    variables = comparison['variables']
    changed = variables['changed'] + variables['added'] + variables['removed']
    lines.append(
        f'- Variables changed: {", ".join(changed)}' if changed else '- Variables: the same.'
    )
    for output in comparison['outputs']:
        lines.append(f'- Output of {output["block_uuid"]}: {output["result"]}')
        for metric, (before, after) in (output.get('metrics') or {}).items():
            lines.append(f'  - MLflow metric {metric}: {before} -> {after}')
    for diff in code.get('diffs', {}).values():
        lines.append('')
        lines.append(diff.rstrip())
    return '\n'.join(lines)


# ---- restoring code ---------------------------------------------------------------


def restore_code(pipeline, run_id: int, destination: str) -> Dict[str, Any]:
    """
    Writes the code a run ran with into destination (a folder named like the project);
    returns the run's manifest.
    """
    recorded = manifest(pipeline, run_id)
    if recorded['code'].get('truncated'):
        raise RunRecordError(
            f'Pipeline run {run_id} read more files than run records keep '
            f'({MAX_FILES} files, {MAX_FILE_BYTES // 1024} KiB each), so its code was not '
            'saved.'
        )
    snapshot = code_snapshot(pipeline, recorded['code']['digest'])
    root = os.path.realpath(destination)
    for relative, entry in snapshot.items():
        path = os.path.realpath(os.path.join(root, relative))
        if os.path.commonpath([root, path]) != root:
            raise RunRecordError(f'The saved code has a path outside the project: {relative}')
        content = _content(entry)
        if hashlib.sha256(content).hexdigest() != recorded['code']['files'].get(relative):
            raise RunRecordError(f'The saved copy of {relative} does not match its digest.')
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'wb') as file:
            file.write(content)
    # The credentials as the project has them now: runs do not keep them (CREDENTIAL_FILES).
    project = os.path.realpath(pipeline.repo_path)
    for folder, _folders, names in os.walk(project):
        _folders[:] = [f for f in _folders if not f.startswith('.') and f not in SKIPPED_FOLDERS]
        for name in names:
            if name in CREDENTIAL_FILES:
                source = os.path.join(folder, name)
                target = os.path.join(root, os.path.relpath(source, project))
                os.makedirs(os.path.dirname(target), exist_ok=True)
                shutil.copyfile(source, target)
    return recorded


# ---- reproducing a run ------------------------------------------------------------


def inactive_trigger(pipeline, name: str, description: Optional[str] = None):
    """
    The pipeline's trigger of that name in this project, made the first time: inactive, so
    schedulers start none of its runs. Runs started outside the schedulers (mage run,
    reproductions, fusion checks) go under one.
    """
    from mage_ai.data_preparation.models.triggers import ScheduleStatus, ScheduleType
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule

    schedule = PipelineSchedule.repo_query.filter(
        PipelineSchedule.name == name,
        PipelineSchedule.pipeline_uuid == pipeline.uuid,
    ).first()
    if schedule is None:
        schedule = PipelineSchedule.create(
            name=name,
            description=description,
            pipeline_uuid=pipeline.uuid,
            repo_path=pipeline.repo_path,
            schedule_type=ScheduleType.API,
            status=ScheduleStatus.INACTIVE,
        )
    return schedule


def reproduction_trigger(pipeline, run_id: int):
    """The inactive trigger the reproductions of a run go under."""
    return inactive_trigger(pipeline, f'Reproduce run {run_id}')


def run_reproduction(pipeline, original, log=print):
    """
    Runs the pipeline (loaded from the restored code) in this process with the original
    run's variables and execution date; returns the new pipeline run.
    """
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.orchestration.fusion_verify import run_in_process
    from mage_ai.orchestration.pipeline_scheduler import (
        configure_pipeline_run_payload,
    )

    payload, _ = configure_pipeline_run_payload(
        reproduction_trigger(pipeline, original.id),
        pipeline.type,
        # Without the original's execution partition: the run stores its own outputs.
        dict(execution_date=original.execution_date, variables=run_variables(original)),
        pipeline=pipeline,
    )
    run = PipelineRun.create(**payload)
    log(f'Reproducing pipeline run {original.id} as pipeline run {run.id}.')
    return run_in_process(run, log=log)


def run_variables(pipeline_run) -> Dict[str, Any]:
    """The run's variables without the ones Mage sets to place its outputs."""
    return {
        key: value for key, value in (pipeline_run.variables or {}).items()
        if key not in STORAGE_VARIABLES
    }


def _absolute_database_url(url: str) -> str:
    """A SQLite URL with a relative path, made absolute for a process in another folder."""
    prefix = 'sqlite:///'
    if url and url.startswith(prefix) and not url.startswith(prefix + '/'):
        return prefix + os.path.abspath(url[len(prefix):])
    return url


def _variables_base(pipeline) -> str:
    """MAGE_DATA_DIR for a copy of the project to share this project's variables."""
    variables_dir = os.path.realpath(pipeline.variable_manager.variables_dir)
    repo_name = os.path.basename(os.path.realpath(pipeline.repo_path))
    if os.path.basename(variables_dir) != repo_name or variables_dir.startswith(('s3', 'gs')):
        raise RunRecordError(
            'Reproducing a run needs the variables in a local folder named like the project '
            f'({variables_dir}).'
        )
    return os.path.dirname(variables_dir)


def _replaced_outputs_by_digest(pipeline, original, reproduced, blocks: List) -> List:
    """
    The comparison, with the blocks whose original outputs a later run replaced judged by
    their recorded digests. mage run keeps one copy of each block's outputs, so after
    another mage run the original's stored values were the newer run's, and a reproduction
    that matched the original was reported as different.
    """
    from mage_ai.orchestration.fusion_verify import BlockResult

    recorded = {b.block_uuid: (b.metrics or {}).get('outputs') for b in original.block_runs}
    again = {b.block_uuid: (b.metrics or {}).get('outputs') for b in reproduced.block_runs}
    judged = []
    for block in blocks:
        digests = recorded.get(block.block_uuid)
        if not digests or output_digests(
            pipeline, block.block_uuid, original.execution_partition,
        ) == digests:
            judged.append(block)
            continue
        replaced = (f'The stored outputs of run {original.id} were replaced by a later run '
                    '(mage run keeps one copy per block)')
        if again.get(block.block_uuid) == digests:
            judged.append(BlockResult(
                block.block_uuid, 'same', f'{replaced}; byte for byte by its recorded digests.',
                block.stage,
            ))
        else:
            judged.append(BlockResult(
                block.block_uuid, 'not compared',
                f'{replaced}; its recorded digests differ from the reproduction, and its '
                'values are gone. Run it from a trigger to keep each run\'s outputs.',
                block.stage,
            ))
    return judged


def reproduce(pipeline, original, log=print, keep: bool = False) -> Dict[str, Any]:
    """
    Restores the code the run ran with into a copy of the project, runs the pipeline there
    with the run's variables and execution date (in its own process, against this project's
    database and variables), and compares each block's outputs with the original run's.
    """
    import shutil
    import tempfile

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db import db_connection_url
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.orchestration.fusion_verify import compare_runs

    recorded = manifest(pipeline, original.id)
    base = _variables_base(pipeline)
    current = environment(pipeline)
    recorded_environment = environment_document(pipeline, recorded['environment']['digest'])
    environment_changes = _changes(
        recorded_environment.get('packages') or {}, current.get('packages') or {},
    )
    runtime_changes = {
        key: [recorded['environment'].get(key), current.get(key)]
        for key in ('python', 'mage', 'platform')
        if recorded['environment'].get(key) != current.get(key)
    }

    workspace = tempfile.mkdtemp(prefix='mage_reproduce_')
    project = os.path.join(workspace, os.path.basename(os.path.realpath(pipeline.repo_path)))
    try:
        restore_code(pipeline, original.id, project)
        report_path = os.path.join(workspace, 'reproduction.json')
        command = [
            sys.executable, '-m', 'mage_ai.cli.main', 'reproduce-run',
            project, pipeline.uuid, str(original.id), '--report', report_path,
        ]
        env = {
            **os.environ,
            'MAGE_DATA_DIR': base,
            'MAGE_DATABASE_CONNECTION_URL': _absolute_database_url(db_connection_url),
            'PYTHONUNBUFFERED': '1',
        }
        env.pop('MAGE_REPO_PATH', None)
        # The same working folder, so relative paths (a SQLite file) mean the same; the
        # restored project comes first on the child's import path.
        process = subprocess.Popen(
            command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding='utf-8', errors='replace',
        )
        # The reproduced run's own log records (INFO and DEBUG lines of its loggers, named
        # after the pipeline: its heartbeat with cpu and memory, each block's progress) are
        # in its log files; forwarded, they were most of `mage reproduce`'s output.
        run_log_prefixes = tuple(f'{level}:{pipeline.uuid}/' for level in ('INFO', 'DEBUG'))
        for line in process.stdout:
            if not line.startswith(run_log_prefixes):
                log(line.rstrip())
        code = process.wait()
        if not os.path.exists(report_path):
            raise RunRecordError(f'The reproduction stopped (exit code {code}).')
        with open(report_path, encoding='utf-8') as file:
            reproduction = json.load(file)
        if reproduction.get('error'):
            raise RunRecordError(reproduction['error'])

        reproduced = PipelineRun.get(reproduction['pipeline_run_id'])
        restored_pipeline = Pipeline.get(pipeline.uuid, repo_path=project)
        blocks = _replaced_outputs_by_digest(
            pipeline,
            original,
            reproduced,
            compare_runs(
                restored_pipeline, original, reproduced, labels=('originally', 'reproduced'),
            ),
        )
        reproduced_record = (reproduced.metrics or {}).get(METRIC) or {}
    finally:
        if not keep:
            shutil.rmtree(workspace, ignore_errors=True)
    return dict(
        original_run_id=original.id,
        reproduced_run_id=reproduced.id,
        status=str(reproduced.status),
        code_restored=reproduced_record.get('code') == recorded['code']['digest'],
        git=recorded.get('git'),
        environment=dict(runtime=runtime_changes, **environment_changes),
        blocks=[dict(
            block_uuid=b.block_uuid, result=b.result, detail=b.detail,
        ) for b in blocks],
        passed=str(reproduced.status) == 'completed' and all(
            b.result in ('same', 'close') for b in blocks
        ),
        workspace=workspace if keep else None,
    )


def format_reproduction(report: Dict[str, Any]) -> str:
    lines = [
        f'Pipeline run {report["original_run_id"]} reproduced as pipeline run '
        f'{report["reproduced_run_id"]} ({report["status"]}).'
    ]
    if not report['code_restored']:
        lines.append('- The restored code does not have the recorded digest.')
    env = report['environment']
    for key, (before, after) in env['runtime'].items():
        lines.append(f'- {key} was {before}, is {after}.')
    if env['changed'] or env['added'] or env['removed']:
        lines.append(
            f'- Packages differ from the original run: {len(env["changed"])} changed, '
            f'{len(env["added"])} added, {len(env["removed"])} removed'
            + (f' ({", ".join(env["changed"][:10])})' if env['changed'] else '') + '.'
        )
    for block in report['blocks']:
        line = f'- {block["block_uuid"]}: {block["result"]}'
        if block.get('detail'):
            line += f'. {block["detail"]}'
        lines.append(line)
    lines.append('Reproduced.' if report['passed'] else 'Not reproduced.')
    return '\n'.join(lines)


# ---------------------------------------------------------------------------------------
# Retention (I-1094). Records were never removed: a pipeline run every minute added 1,440
# manifests a day. Manifests older than the retention go, then the code sets, environments
# and file contents no remaining manifest refers to. Unreferenced files newer than the
# retention stay too: a run being recorded writes its contents before its manifest.

RETENTION_ENV = 'MAGE_RUN_RECORDS_RETENTION_DAYS'
DEFAULT_RETENTION_DAYS = 30
# Written by each prune; a process that cached which contents exist forgets them when it
# changes, so a code set saved again after a prune writes its contents again.
GENERATION_FILE = 'generation'
PRUNED_FILE = 'pruned.json'
DAY_SECONDS = 86400


def retention_days() -> Optional[float]:
    """Days run records are kept; None keeps them forever (0 or off)."""
    value = os.getenv(RETENTION_ENV, str(DEFAULT_RETENTION_DAYS)).strip().lower()
    if value in ('', '0', 'off', 'false', 'never'):
        return None
    try:
        days = float(value)
    except ValueError:
        return DEFAULT_RETENTION_DAYS
    return days if days > 0 else None


def _generation(root: str) -> str:
    try:
        with open(os.path.join(root, GENERATION_FILE), encoding='utf-8') as file:
            return file.read().strip()
    except OSError:
        return ''


def _files_under(folder: str):
    for directory, _, names in os.walk(folder):
        for name in names:
            if name.endswith('.json'):
                yield os.path.join(directory, name)


def _read_json(path: str) -> Any:
    try:
        with open(path, encoding='utf-8') as file:
            return json.load(file)
    except (OSError, ValueError):
        return None


def prune(root: str, older_than_days: float, dry_run: bool = False,
          now: Optional[float] = None) -> Dict[str, Any]:
    """
    Removes the manifests of runs last recorded more than older_than_days ago, then the code
    sets, environments and contents no remaining manifest refers to (and older than that
    too). Local records folders only; returns counts and bytes. One prune at a time: a
    prune that finds another running returns skipped.
    """
    import fcntl

    if '://' in root:
        return dict(skipped='records in object storage: use the bucket\'s lifecycle rules')
    if not os.path.isdir(root):
        return dict(manifests=0, code=0, environments=0, blobs=0, bytes=0)
    now = time.time() if now is None else now
    cutoff = now - older_than_days * DAY_SECONDS
    lock = open(os.path.join(root, '.prune.lock'), 'ab')
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return dict(skipped='another prune is running')
        report = dict(manifests=0, code=0, environments=0, blobs=0, bytes=0)

        def remove(path: str, kind: str) -> None:
            size = sum(os.path.getsize(p) for p in _files_under(path)) \
                if os.path.isdir(path) else os.path.getsize(path)
            report[kind] += len(list(_files_under(path))) if os.path.isdir(path) else 1
            report['bytes'] += size
            if not dry_run:
                shutil.rmtree(path) if os.path.isdir(path) else os.remove(path)

        # Manifests: a run's folder goes when its newest manifest is older than the cutoff.
        kept_manifests = []
        runs = os.path.join(root, 'runs')
        for pipeline_folder in (os.scandir(runs) if os.path.isdir(runs) else []):
            if not pipeline_folder.is_dir():
                continue
            for run in os.scandir(pipeline_folder.path):
                if not run.is_dir():
                    continue
                manifests = list(_files_under(run.path))
                newest = max((os.path.getmtime(p) for p in manifests), default=0)
                if newest < cutoff:
                    remove(run.path, 'manifests')
                else:
                    kept_manifests += manifests
        # What the remaining manifests refer to.
        code_sets, envs, blobs = set(), set(), set()
        for path in kept_manifests:
            manifest = _read_json(path) or {}
            code = manifest.get('code') or {}
            if code.get('digest'):
                code_sets.add(code['digest'])
            blobs.update((code.get('files') or {}).values())
            env = (manifest.get('environment') or {}).get('digest')
            if env:
                envs.add(env)
        # The contents of every code set that stays: one a kept manifest names, and one
        # newer than the cutoff (saved or reused by a run whose manifest is not written yet).
        recent_sets = {
            os.path.basename(path)[:-len('.json')]
            for path in _files_under(os.path.join(root, 'code'))
            if os.path.getmtime(path) >= cutoff
        }
        for digest in code_sets | recent_sets:
            stored = _read_json(os.path.join(root, 'code', f'{digest}.json'))
            if isinstance(stored, dict) and stored.get('format') == CODE_FORMAT:
                blobs.update(stored['files'].values())

        def unreferenced(folder: str, keep: set, kind: str) -> None:
            for path in list(_files_under(os.path.join(root, folder))):
                digest = os.path.basename(path)[:-len('.json')]
                if digest not in keep and os.path.getmtime(path) < cutoff:
                    remove(path, kind)

        unreferenced('code', code_sets, 'code')
        unreferenced('environments', envs, 'environments')
        unreferenced(BLOBS_FOLDER, blobs, 'blobs')
        if not dry_run:
            with open(os.path.join(root, GENERATION_FILE), 'w', encoding='utf-8') as file:
                file.write(str(now))
            with open(os.path.join(root, PRUNED_FILE), 'w', encoding='utf-8') as file:
                json.dump(dict(at=now, older_than_days=older_than_days, **report), file)
        return report
    finally:
        lock.close()


def prune_now_and_then(pipeline) -> None:
    """After a run is recorded: prune its project's records at most once a day, in the
    background, when a retention is set and the records are local."""
    days = retention_days()
    if days is None:
        return
    root = _root(pipeline)
    if '://' in root:
        return
    last = _read_json(os.path.join(root, PRUNED_FILE)) or {}
    if time.time() - float(last.get('at') or 0) < DAY_SECONDS:
        return
    threading.Thread(target=_prune_quietly, args=(root, days), daemon=True,
                     name='run-records-prune').start()


def _prune_quietly(root: str, days: float) -> None:
    try:
        report = prune(root, days)
    except Exception as error:  # noqa: BLE001 - a prune must never fail a run
        print(f'[WARNING] Pruning run records in {root} failed: {error}')
        return
    if report.get('manifests'):
        print(f'[INFO] Run records older than {days:g} days removed: {report["manifests"]} '
              f'manifests, {report["bytes"]} bytes.')
