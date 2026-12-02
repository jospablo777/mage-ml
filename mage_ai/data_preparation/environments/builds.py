"""
Building environments with uv: pipeline environments, workers prepared into a staging folder
and renamed into place, and the checks that they import.
"""
import importlib.metadata
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from mage_ai.shared.processes import HAS_PROCESS_GROUPS, stop_process_group

from .base import (
    BUILD_TIMEOUT_SECONDS,
    EXCHANGE_PACKAGES,
    MARKER,
    Environment,
    NamedWorker,
    PipelineEnvironmentError,
    _locks,
    _locks_guard,
    _requirement_name,
    _uv,
    environments_dir,
    uv_env,
)


def pipeline_environment(pipeline) -> Optional[Environment]:
    """The environment the pipeline declares, or None when its blocks use Mage's."""
    config = getattr(pipeline, 'environment', None)
    if not config:
        return None
    if isinstance(config, dict) and config.get('worker'):
        if config.get('requirements'):
            raise PipelineEnvironmentError(
                f'The environment of pipeline {pipeline.uuid} names both a worker and '
                'requirements; a worker holds its packages in its own pyproject.toml.'
            )
        return None
    if isinstance(config, dict) and not (config.get('requirements') or config.get('python')):
        # Only the R or Rust blocks' environments (block_environments.py): Python blocks
        # use Mage's.
        return None
    if not isinstance(config, dict):
        raise PipelineEnvironmentError(
            f'The environment of pipeline {pipeline.uuid} must be a mapping with '
            'requirements and, optionally, python.'
        )
    requirements = config.get('requirements') or []
    if isinstance(requirements, str):
        path = Path(pipeline.dir_path) / requirements
        if not path.is_file():
            raise PipelineEnvironmentError(
                f'Pipeline {pipeline.uuid} names the requirements file {requirements}, which '
                f'does not exist in {pipeline.dir_path}.'
            )
        requirements = path.read_text().splitlines()
    python = str(config.get('python') or f'{sys.version_info.major}.{sys.version_info.minor}')
    return environment_for(requirements, python)


def environment_for(requirements: List[str], python: Optional[str] = None) -> Environment:
    """An environment with these requirements, the exchange packages at Mage's versions."""
    python = python or f'{sys.version_info.major}.{sys.version_info.minor}'
    lines = []
    for line in requirements:
        line = str(line).split('#', 1)[0].strip()
        if line:
            lines.append(line)
    named = {_requirement_name(line) for line in lines}
    pins = []
    for package in EXCHANGE_PACKAGES:
        if package in named:
            continue
        try:
            pins.append(f'{package}=={importlib.metadata.version(package)}')
        except importlib.metadata.PackageNotFoundError:
            continue
    return Environment(python=python, requirements=tuple(lines), pins=tuple(pins))


def _process_lock(identity: str) -> threading.Lock:
    with _locks_guard:
        return _locks.setdefault(identity, threading.Lock())


def ensure(environment: Environment, log=print) -> Path:
    """The environment's interpreter, built first when it does not exist."""
    if (environment.directory / MARKER).is_file():
        return environment.python_executable
    try:
        import fcntl
    except ImportError:  # Windows: builds are serialized within the process only.
        fcntl = None

    root = environments_dir()
    root.mkdir(parents=True, exist_ok=True)
    with _process_lock(environment.identity):
        with open(root / f'{environment.identity[:24]}.lock', 'w') as lock_file:
            # Another process may be building the same environment; wait for it.
            if fcntl is not None:
                fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                if not (environment.directory / MARKER).is_file():
                    if isinstance(environment, NamedWorker):
                        _build_worker(environment, log)
                    else:
                        _build(environment, log)
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_file, fcntl.LOCK_UN)
    return environment.python_executable


def _run(command: List[str], log) -> None:
    _run_with_env(command, log, None)


def _run_with_env(command: List[str], log, env: Optional[Dict[str, str]]) -> None:
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        encoding='utf-8', errors='replace', start_new_session=HAS_PROCESS_GROUPS,
        env=uv_env(env),
    )
    timed_out = threading.Event()

    def stop():
        timed_out.set()
        stop_process_group(process)

    # A timer: uv can wait on the network without printing or closing its output.
    timer = threading.Timer(BUILD_TIMEOUT_SECONDS, stop)
    timer.daemon = True
    timer.start()
    lines = []
    try:
        for line in process.stdout:
            lines.append(line.rstrip())
            log(line.rstrip())
        code = process.wait()
    except BaseException:
        stop_process_group(process)
        raise
    finally:
        timer.cancel()
    if timed_out.is_set():
        raise PipelineEnvironmentError(
            f'Building the environment took longer than {BUILD_TIMEOUT_SECONDS} seconds.'
        )
    if code != 0:
        raise PipelineEnvironmentError(
            f'Building the environment failed ({" ".join(command[:3])}):\n'
            + '\n'.join(lines[-30:])
        )


def _build(environment: Environment, log) -> None:
    uv = _uv()
    final = environment.directory
    staging = final.parent / f'{final.name}.staging-{os.getpid()}'
    shutil.rmtree(staging, ignore_errors=True)
    log(f'Building the pipeline environment {final.name} (Python {environment.python}); '
        'later runs reuse it.')
    try:
        _run([uv, 'venv', '--relocatable', '--python', environment.python, str(staging)], log)
        python = staging / ('Scripts/python.exe' if sys.platform == 'win32' else 'bin/python')
        with tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False) as file:
            file.write('\n'.join(environment.requirements + environment.pins) + '\n')
            requirements_path = file.name
        try:
            # Compiled now, while people wait for the build, not on the first block run
            # (pandas and pyarrow took 12 s there).
            _run([uv, 'pip', 'install', '--compile-bytecode', '--python', str(python), '-r',
                  requirements_path], log)
        finally:
            os.unlink(requirements_path)
        frozen = subprocess.run(
            [uv, 'pip', 'freeze', '--python', str(python)],
            capture_output=True, text=True, timeout=120,
        ).stdout.splitlines()
        (staging / MARKER).write_text(json.dumps(dict(
            identity=environment.identity,
            python=environment.python,
            requirements=list(environment.requirements),
            pins=list(environment.pins),
            packages=frozen,
        ), indent=2) + '\n')
        shutil.rmtree(final, ignore_errors=True)
        os.replace(staging, final)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _check_project_name(worker: NamedWorker) -> None:
    """
    A project named like one of its dependencies (a worker "pandas" that lists pandas): uv
    takes the project for the package, so the lock fails on a version or, unpinned, the
    package is never installed and the blocks fail on import.
    """
    import tomllib

    project = tomllib.loads(
        (Path(worker.definition) / 'pyproject.toml').read_text()).get('project') or {}
    name = (project.get('name') or '').lower().replace('_', '-').replace('.', '-')
    for dependency in project.get('dependencies') or []:
        required = (_requirement_name(dependency) or '').replace('.', '-')
        if name and required == name:
            raise PipelineEnvironmentError(
                f'Python worker "{worker.alias}": its project is named "{project["name"]}", '
                f'like the package it needs, so uv would take the project for the package. '
                f'Rename it in {worker.relative_definition()}/pyproject.toml, such as '
                f'name = "mageml-worker-{worker.alias}", and lock it again.'
            )


def _build_worker(worker: NamedWorker, log) -> None:
    _check_project_name(worker)
    uv = _uv()
    definition = Path(worker.definition)
    relative = worker.relative_definition()
    if not (definition / 'uv.lock').is_file():
        raise PipelineEnvironmentError(
            f'Python worker "{worker.alias}" has no uv.lock. Run "uv lock" in {relative} and '
            'commit the result.'
        )
    final = worker.directory
    staging = final.parent / f'{final.name}.staging-{os.getpid()}'
    shutil.rmtree(staging, ignore_errors=True)
    log(f'Preparing Python worker {worker.alias} (Python {worker.python}) in {final.name}.')
    try:
        _run([uv, 'venv', '--relocatable', '--python', worker.python, str(staging)], log)
        environment = dict(os.environ, UV_PROJECT_ENVIRONMENT=str(staging))
        environment.pop('VIRTUAL_ENV', None)
        try:
            _run_with_env(
                # --compile-bytecode: compiled while people wait for the prepare, not on
                # the first block run (pandas and pyarrow took 12 s there).
                [uv, 'sync', '--locked', '--no-dev', '--no-install-project', '--compile-bytecode',
                 '--project', str(definition)],
                log, environment,
            )
        except PipelineEnvironmentError as error:
            text = str(error)
            if 'lockfile' in text.lower() and 'update' in text.lower():
                raise PipelineEnvironmentError(
                    f'Python worker "{worker.alias}": uv.lock does not match pyproject.toml. '
                    f'Run "uv lock" in {relative} and commit the result.'
                ) from error
            raise PipelineEnvironmentError(
                f'Python worker "{worker.alias}" could not be prepared: {text}'
            ) from error
        _check_python(worker, staging)
        python = staging / ('Scripts/python.exe' if sys.platform == 'win32' else 'bin/python')
        _import_once(python, worker, log)
        frozen = subprocess.run(
            [uv, 'pip', 'freeze', '--python', str(python)],
            capture_output=True, text=True, timeout=120,
        ).stdout.splitlines()
        (staging / MARKER).write_text(json.dumps(dict(
            identity=worker.identity,
            worker=worker.alias,
            definition=relative,
            # The worker's folder, which _remove_superseded matches environments by.
            source=str(definition.resolve()),
            prepared_at=time.time(),
            digest=worker.digest,
            python=worker.python,
            packages=frozen,
        ), indent=2) + '\n')
        # An environment left without its marker (a cleanup stopped halfway) would make the
        # replace fail on a folder that is not empty, every time.
        shutil.rmtree(final, ignore_errors=True)
        os.replace(staging, final)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    _remove_superseded(worker, log)


# Environments of one worker folder kept: the current one and the one before, which a run
# that started before the change may still use.
KEPT_ENVIRONMENTS = 2


def _remove_superseded(worker: NamedWorker, log) -> None:
    """
    Removes the environments of the worker's folder older than the last KEPT_ENVIRONMENTS:
    each change of its lock prepares a new one, and a Feast worker's is about a gigabyte.
    Environments of other folders and projects are not touched.
    """
    source = str(Path(worker.definition).resolve())
    found = []
    for marker in environments_dir().glob(f'*/{MARKER}'):
        try:
            recorded = json.loads(marker.read_text())
        except (OSError, ValueError):
            continue
        if recorded.get('source') == source:
            found.append((recorded.get('prepared_at') or 0, marker.parent))
    for _, directory in sorted(found, reverse=True)[KEPT_ENVIRONMENTS:]:
        if directory == worker.directory:
            continue
        log(f'Removing the superseded environment {directory.name} of {worker.alias}.')
        # The marker first: a removal stopped halfway leaves an environment never used.
        (directory / MARKER).unlink(missing_ok=True)
        shutil.rmtree(directory, ignore_errors=True)


# Imports, in the new environment, the table libraries and the modules of the packages the
# worker lists; prints the ones that fail.
_IMPORT_ONCE = """
import importlib, importlib.metadata as metadata, json, sys
wanted = {name.lower().replace('_', '-') for name in json.loads(sys.argv[1])}
modules = ['pyarrow', 'pandas', 'polars', 'numpy']
for module, distributions in metadata.packages_distributions().items():
    if module.startswith('_') or module in modules:
        continue
    if any(d.lower().replace('_', '-') in wanted for d in distributions):
        modules.append(module)
for module in modules:
    try:
        importlib.import_module(module)
    except ModuleNotFoundError as error:
        if error.name != module:
            print(f'{module}: {error}')
    except Exception as error:
        print(f'{module}: {type(error).__name__}: {error}')
"""


def _import_once(python: Path, worker: NamedWorker, log) -> None:
    """
    Imports the worker's packages once, as the prepare's last step: the first load of
    freshly installed native libraries is slow (11.6 s for pandas and pyarrow on macOS,
    which checks new binaries; 0.2 s after), and it is paid here instead of in the first
    block run. A package that does not import is reported; the prepare still completes,
    as some import only with a GPU or credentials.
    """
    import tomllib

    try:
        project = tomllib.loads(
            (Path(worker.definition) / 'pyproject.toml').read_text()).get('project') or {}
    except (OSError, tomllib.TOMLDecodeError):
        project = {}
    names = [n for n in (_requirement_name(d) for d in project.get('dependencies') or []) if n]
    started = time.monotonic()
    try:
        result = subprocess.run(
            [str(python), '-c', _IMPORT_ONCE, json.dumps(names)],
            capture_output=True, text=True, timeout=600,
        )
    except subprocess.TimeoutExpired:
        log('Importing its packages took over 10 minutes; the first block run will finish it.')
        return
    for line in (result.stdout + result.stderr).strip().splitlines()[-20:]:
        log(f'Could not import {line}')
    log(f'Imported its packages once ({time.monotonic() - started:.1f} s), so the first block '
        'run starts at once.')


def _check_python(worker: NamedWorker, environment: Path) -> None:
    """uv sync replaces an environment whose Python its requires-python does not allow; a
    worker must run on the Python it says (the pages, the combine check and exports use it)."""
    try:
        config = (environment / 'pyvenv.cfg').read_text()
    except OSError:
        return
    found = next((line.split('=', 1)[1].strip() for line in config.splitlines()
                  if line.split('=', 1)[0].strip() in ('version_info', 'version')), None)
    if not found:
        return
    wanted = worker.python.removeprefix('cpython-').removeprefix('python')
    if found.split('.')[:2] != wanted.split('.')[:2]:
        raise PipelineEnvironmentError(
            f'Python worker "{worker.alias}" asks for Python {worker.python}, and its '
            f'requires-python made uv use Python {found}. Make .python-version and '
            f'requires-python in {worker.relative_definition()} agree, and lock it again.'
        )


def prepare(worker: NamedWorker, log=print) -> Path:
    """Builds the worker's environment from its lock when needed; returns its interpreter."""
    return ensure(worker, log)


# Prepare jobs the API started, by (project, alias): their state and every line uv printed.
_prepare_jobs: Dict[Tuple[str, str], Dict] = {}
_prepare_jobs_lock = threading.Lock()
