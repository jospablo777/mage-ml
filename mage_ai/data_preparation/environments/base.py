"""
What the rest shares: errors, environments and named workers as values, sizes in bytes, and
running uv.
"""
import functools
import hashlib
import json
import logging
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional, Tuple

logger = logging.getLogger(__name__)

ENVIRONMENTS_DIR_ENV = 'MAGE_ENVIRONMENTS_DIR'
MARKER = 'mage-environment.json'
# The packages that pass tables between Mage and the block, pinned to Mage's versions.
EXCHANGE_PACKAGES = ('pandas', 'pyarrow', 'polars', 'numpy')
BUILD_TIMEOUT_SECONDS = int(os.getenv('MAGE_ENVIRONMENT_BUILD_TIMEOUT_SECONDS') or 1800)
SUPPORTED_BLOCK_TYPES = ('data_loader', 'transformer', 'data_exporter', 'custom')
WORKER = Path(__file__).resolve().parents[2] / 'pipeline_services' / 'runtime' / 'worker.py'

_locks: Dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


class PipelineEnvironmentError(Exception):
    pass


@dataclass(frozen=True)
class Environment:
    python: str
    requirements: Tuple[str, ...]
    pins: Tuple[str, ...]

    @property
    def identity(self) -> str:
        payload = json.dumps(dict(
            version=1,
            python=self.python,
            requirements=list(self.requirements),
            pins=list(self.pins),
            platform=f'{sys.platform}-{platform.machine()}',
            uv=_uv_version(),
        ), sort_keys=True)
        return hashlib.sha256(payload.encode()).hexdigest()

    @property
    def directory(self) -> Path:
        return environments_dir() / self.identity[:24]

    @property
    def python_executable(self) -> Path:
        if sys.platform == 'win32':
            return self.directory / 'Scripts' / 'python.exe'
        return self.directory / 'bin' / 'python'


WORKERS_DIR = 'python_workers'
# What selects MageML's own Python for a block in a pipeline with a worker.
BUILTIN_WORKERS = ('mage', 'builtin')


def normalized_alias(name: str) -> str:
    import re

    return re.sub(r'[-_.]+', '-', str(name).strip()).lower()


@dataclass(frozen=True)
class NamedWorker:
    """A Python worker: a uv project in python_workers/<folder>/, prepared with its lock.
    Its pyproject.toml may name it for people, under [tool.mageml.worker]: label ("Feast
    worker"), description, and combine = false to keep it apart from other workers."""

    alias: str
    definition: str
    python: str
    digest: str
    label: Optional[str] = None
    description: Optional[str] = None
    combine: bool = True
    # The memory its processes may use, in bytes ([tool.mageml.worker] memory = "4 GiB").
    memory_limit: Optional[int] = None

    @property
    def display_name(self) -> str:
        return self.label or self.alias

    @property
    def identity(self) -> str:
        payload = json.dumps(dict(
            version=1,
            kind='worker',
            digest=self.digest,
            python=self.python,
            platform=f'{sys.platform}-{platform.machine()}',
            uv=_uv_version(),
        ), sort_keys=True)
        return hashlib.sha256(payload.encode()).hexdigest()

    @property
    def directory(self) -> Path:
        return environments_dir() / self.identity[:24]

    @property
    def python_executable(self) -> Path:
        if sys.platform == 'win32':
            return self.directory / 'Scripts' / 'python.exe'
        return self.directory / 'bin' / 'python'

    @property
    def prepared(self) -> bool:
        return (self.directory / MARKER).is_file()

    def relative_definition(self) -> str:
        return f'{WORKERS_DIR}/{Path(self.definition).name}'


_UNITS = dict(b=1, k=10 ** 3, m=10 ** 6, g=10 ** 9, t=10 ** 12,
              ki=2 ** 10, mi=2 ** 20, gi=2 ** 30, ti=2 ** 40)


def parse_bytes(value) -> Optional[int]:
    """'4 GiB', '512MB', '2g' or a number of bytes; None for nothing."""
    if value is None or value == '':
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number, unit = float(value), 'b'
    else:
        match = re.fullmatch(r'\s*([0-9]+(?:\.[0-9]+)?)\s*([kmgt]i?)?b?\s*', str(value).lower())
        if not match:
            raise ValueError(f'"{value}" is not a size, such as 4 GiB or 512 MB.')
        number, unit = float(match.group(1)), match.group(2) or 'b'
    size = int(number * _UNITS[unit])
    if size < 64 * 2 ** 20:
        raise ValueError(f'"{value}" is less than 64 MiB, too little for Python to start.')
    return size


def format_bytes(size: int) -> str:
    for unit, factor in (('GiB', 2 ** 30), ('MiB', 2 ** 20)):
        if size >= factor:
            return f'{size / factor:.1f}'.rstrip('0').rstrip('.') + f' {unit}'
    return f'{size} bytes'


def environments_dir() -> Path:
    configured = os.getenv(ENVIRONMENTS_DIR_ENV)
    if configured:
        return Path(configured)
    cache = os.getenv('XDG_CACHE_HOME') or os.path.join(os.path.expanduser('~'), '.cache')
    return Path(cache) / 'mage' / 'environments'


def uv_env(base: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    """
    The environment to run uv in: without colors, which uv prints with FORCE_COLOR set (as
    Playwright sets it for the server) even without a terminal, and which would reach
    messages as escape codes. And without UV_PYTHON, which images with uv often set: uv puts
    it before the Python that a worker asks for.
    """
    env = dict(os.environ if base is None else base, NO_COLOR='1')
    env.pop('UV_PYTHON', None)
    return env


def plain(text: str) -> str:
    """Text a program printed, without the terminal's color escape codes."""
    return _ESCAPES.sub('', text or '')


_ESCAPES = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')


def _uv() -> str:
    uv = shutil.which('uv')
    if uv is not None:
        return uv
    # Not on PATH, as in a systemd service, whose PATH has no ~/.local/bin: beside this
    # Python (the uv package), then where uv's installers put it.
    name = 'uv.exe' if os.name == 'nt' else 'uv'
    home = Path.home()
    folders = [Path(sys.executable).parent]
    if os.getenv('XDG_BIN_HOME'):
        folders.append(Path(os.environ['XDG_BIN_HOME']))
    folders += [home / '.local' / 'bin', home / '.cargo' / 'bin']
    for folder in folders:
        candidate = folder / name
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    raise PipelineEnvironmentError(
        'Pipeline environments are built with uv, which is not installed: '
        'https://docs.astral.sh/uv/ (the Mage Docker image has it).'
    )


def _uv_version() -> str:
    """uv's version, asked once per uv binary: every worker's identity includes it."""
    try:
        uv = _uv()
        return _uv_version_of(uv, os.stat(uv).st_mtime_ns)
    except (OSError, PipelineEnvironmentError):
        return 'unknown'


@functools.lru_cache(maxsize=8)
def _uv_version_of(uv: str, modified: int) -> str:
    try:
        return subprocess.run(
            [uv, '--version'], capture_output=True, text=True, timeout=30,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return 'unknown'


def _requirement_name(line: str) -> Optional[str]:
    import re

    match = re.match(r'\s*([A-Za-z0-9][A-Za-z0-9._-]*)', line)
    return match.group(1).lower().replace('_', '-') if match else None
