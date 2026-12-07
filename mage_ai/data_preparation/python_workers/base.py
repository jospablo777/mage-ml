"""
What the rest shares: the server's platform, MageML's own environment, and reading and
writing a worker's pyproject.toml and lock.
"""
import hashlib
import os
import platform
import sys
import threading
from pathlib import Path
from typing import Dict, Optional

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError

# A security check of a lock is kept this long: advisories appear every day, uv audit
# takes seconds.
AUDIT_SECONDS = 12 * 3600
# A preview is applied within this time, or previewed again.
PREVIEW_SECONDS = 30 * 60


def server_platform() -> str:
    """The platform this server prepares workers for, as the lock sizes name it."""
    machine = platform.machine().lower()
    if sys.platform == 'darwin':
        return 'macos-arm64'
    return 'linux-aarch64' if machine in ('aarch64', 'arm64') else 'linux-x86_64'


# The packages shown for MageML's own Python, the ones blocks most often care about.
MAGEML_PACKAGES = ('mage-ml', 'pandas', 'polars', 'pyarrow', 'numpy', 'scikit-learn',
                   'sqlalchemy', 'mlflow')


def mageml_environment() -> Dict:
    """
    MageML's own Python, the default worker: where it comes from and how to change it. Read
    only in the app on purpose: changing it means uv syncing the environment the server runs
    in, which can leave a running process with half of a package's files, or pin a version
    MageML cannot start with, and then the page to undo it is gone; in a Docker image the
    change is lost on restart. So the page says how to change it with uv, then restart, and
    that a worker is the place for the packages of some blocks.
    """
    import importlib.metadata

    prefix = Path(sys.prefix)
    project = None
    for folder in (prefix.parent, Path.cwd()):
        candidate = folder / 'pyproject.toml'
        try:
            text = candidate.read_text(encoding='utf-8')
        except OSError:
            continue
        if 'mage-ml' in text or 'mage_ml' in text or 'mage-ai' in text:
            project = candidate
            break
    if Path('/.dockerenv').exists() or str(prefix) == '/opt/mage':
        kind = 'docker'
    elif project is not None:
        kind = 'project'
    elif f'{os.sep}uv{os.sep}tools{os.sep}' in str(prefix):
        kind = 'uv_tool'
    else:
        kind = 'environment'
    example = 'scikit-learn'
    if kind == 'project':
        folder = str(project.parent)
        commands = [f'cd "{folder}"', f'uv add {example}', f'uv remove {example}',
                    'uv lock --upgrade-package pandas && uv sync']
    elif kind == 'uv_tool':
        commands = [f'uv tool install mage-ml --with {example} --reinstall']
    elif kind == 'docker':
        import shutil

        # The MageML image has MageML in /opt/mage and uv; another image (MageML installed
        # into python:3.12-slim, say) may have neither, and was told "the MageML image" and
        # a uv command it could not run.
        in_image = str(prefix) == '/opt/mage'
        install = (
            f'uv pip install --python {sys.executable}'
            if in_image or shutil.which('uv') else f'{sys.executable} -m pip install'
        )
        commands = [
            '# In your own Dockerfile, from the MageML image you run:' if in_image
            else '# In the Dockerfile of the image MageML runs in:',
            f'RUN {install} {example}',
        ]
    else:
        commands = [f'uv pip install --python {sys.executable} {example}']
    # By name: a package can be listed twice (an egg-info next to its installed copy).
    versions = {}
    for distribution in importlib.metadata.distributions():
        name = (distribution.metadata.get('Name') or '').lower().replace('_', '-')
        if name:
            versions.setdefault(name, distribution.version)
    count = len(versions)
    packages = [dict(name=n, version=versions[n]) for n in MAGEML_PACKAGES if n in versions]
    return dict(
        name='mage',
        builtin=True,
        label='MageML (default)',
        python=f'{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}',
        prefix=str(prefix),
        project=str(project) if project else None,
        kind=kind,
        commands=commands,
        package_count=count,
        main_packages=packages,
    )


def _project(worker) -> Dict:
    """The worker's [project] table, its dependencies a list of strings whatever the file says."""
    import tomllib

    project = tomllib.loads(
        (Path(worker.definition) / 'pyproject.toml').read_text(encoding='utf-8')).get('project')
    project = dict(project) if isinstance(project, dict) else {}
    dependencies = project.get('dependencies')
    project['dependencies'] = ([str(d) for d in dependencies]
                               if isinstance(dependencies, list) else [])
    return project


def _lock_text(worker) -> Optional[str]:
    path = Path(worker.definition) / 'uv.lock'
    return path.read_text(errors='replace', encoding='utf-8') if path.is_file() else None


def _digest(text: Optional[str]) -> str:
    return hashlib.sha256((text or '').encode()).hexdigest()


def _worker(repo_path: str, alias: str, broken_ok: bool = False):
    """
    The worker named alias. With broken_ok, also one whose pyproject.toml cannot be read,
    for the calls that fix or remove it (detail, save_pyproject, delete): it has the alias,
    folder and Python those use.
    """
    workers, broken = environments._scan_workers(repo_path)
    name = environments.normalized_alias(alias or '')
    worker = workers.get(name)
    if worker is None and broken_ok and name in broken:
        return _BrokenWorker(repo_path, name, broken[name])
    if worker is None and name in broken:
        raise PipelineEnvironmentError(
            f'Python worker {name} cannot be used: {broken[name]["reason"]}')
    if worker is None:
        raise PipelineEnvironmentError(
            f'There is no Python worker {alias}; workers: {", ".join(workers) or "none"}.')
    return worker


class _BrokenWorker:
    """A worker whose pyproject.toml cannot be read, as far as fixing or removing it goes."""

    def __init__(self, repo_path: str, alias: str, info: Dict[str, str]):
        self.alias = alias
        self.definition = str(Path(repo_path) / info['definition'])
        self.broken = info['reason']
        version_file = Path(self.definition) / '.python-version'
        try:
            self.python = version_file.read_text(encoding='utf-8').strip()
        except OSError:
            self.python = f'{sys.version_info.major}.{sys.version_info.minor}'
        self.directory = None

    def relative_definition(self) -> str:
        return f'{environments.WORKERS_DIR}/{Path(self.definition).name}'


def _write(path: Path, text: str) -> None:
    """Replaces a file in one step: a reader sees the old or the new one."""
    staging = path.with_name(f'.{path.name}.{os.getpid()}.tmp')
    staging.write_text(text, encoding='utf-8')
    os.replace(staging, path)


_previews: Dict[str, Dict] = {}
_previews_lock = threading.Lock()


_audits_running: Dict[str, threading.Thread] = {}
_audits_lock = threading.Lock()


def _lock_packages(lock: str, python: str) -> str:
    import column_atlas_native

    return column_atlas_native.worker_lock_packages(lock, server_platform(), python)
