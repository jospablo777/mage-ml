"""
The Rust environment of a Mage project: a Cargo workspace in <project>/rust.

    rust/Cargo.toml           the dependencies every Rust block can use; users add crates
    rust/Cargo.lock           the resolved versions, written by the first build
    rust/rust-toolchain.toml  the Rust version
    rust/.mage/sdk            a copy of Mage's block runtime (the `mage` crate)
    rust/.mage/blocks/<name>  a generated crate per block: the block's code and a main

Commit the first three; .mage is generated and ignored. Compiled code goes to a target
directory outside the project, shared by every project on the machine, so dependencies
compile once.
"""
import hashlib
import os
import re
import shutil
import tempfile
import threading
import time
import tomllib
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple

from mage_ai.shared.io import copy_tree_as_new

SDK_SOURCE = Path(__file__).parent / 'sdk'
RUST_VERSION = '1.98.0'
# Folders of a block crate that cargo writes; never copied with the SDK.
_SKIP = {'target', '.git', '__pycache__'}

CARGO_TOML = '''# The Rust environment of this MageML project. Every Rust block can use the crates
# under [workspace.dependencies]: add one there, such as `regex = "1"`, and run the block.
# Polars comes with MageML's `mage` crate (use mage::prelude::*); to enable more Polars
# features, add polars here with the same version and the features you need.

[workspace]
resolver = "3"
members = [".mage/blocks/*"]

[workspace.dependencies]
# A block that uses mage::mysql, mage::mssql, mage::mongodb, mage::clickhouse,
# mage::duckdb (compiled at the first build), mage::redis, mage::storage (S3, GCS and Azure
# files) or mage::onnx (ONNX Runtime, downloaded at the first build) turns on that feature
# itself. A feature listed here is on for every block.
mage-block = { path = ".mage/sdk", features = ["postgres"] }
anyhow = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
rayon = "1"
# HTTP for API loaders and exporters; rustls, no system OpenSSL.
ureq = { version = "3", features = ["json"] }

# Fast rebuilds with optimized code: a block recompiles in about a second once the
# dependencies are built.
[profile.release]
opt-level = 3
codegen-units = 16
incremental = true
debug = false
lto = false
# A third smaller binaries; panics still name the file and line. Remove for function
# names in RUST_BACKTRACE traces.
strip = "symbols"

''' + '''
# The SQL Server driver as MageML patched it (.mage/sdk/vendor/tiberius/PATCHES.md):
# bulk loads into datetimeoffset and time columns of a scale under 7 failed on SQL Server.
[patch.crates-io]
tiberius = { path = ".mage/sdk/vendor/tiberius" }
'''

TOOLCHAIN_TOML = f'''[toolchain]
channel = "{RUST_VERSION}"
profile = "minimal"
'''

GITIGNORE = '.mage/\n'

# The patch every Rust environment carries (CARGO_TOML), added to one made before it.
TIBERIUS_PATCH = 'tiberius = { path = ".mage/sdk/vendor/tiberius" }'


def ensure_patches(cargo_toml: Path) -> bool:
    """
    Adds MageML's [patch.crates-io] entry for tiberius to a project's Cargo.toml made before
    it, changing nothing else in the file; one that patches tiberius itself is left as it is.
    Returns whether the file changed.
    """
    text = cargo_toml.read_text(encoding='utf-8')
    try:
        manifest = tomllib.loads(text)
    except tomllib.TOMLDecodeError:
        # dependencies() says what is wrong with it.
        return False
    patches = (manifest.get('patch') or {}).get('crates-io') or {}
    if 'tiberius' in patches:
        return False
    header = re.search(r'^\[patch\.crates-io\][ \t]*(#.*)?$', text, re.M)
    if header:
        at = header.end()
        text = f'{text[:at]}\n{TIBERIUS_PATCH}{text[at:]}'
    else:
        text = (text.rstrip('\n') + '\n\n# The SQL Server driver as MageML patched it '
                '(.mage/sdk/vendor/tiberius/PATCHES.md).\n[patch.crates-io]\n'
                f'{TIBERIUS_PATCH}\n')
    cargo_toml.write_text(text, encoding='utf-8')
    return True


class RustWorkspaceError(Exception):
    pass


@dataclass(frozen=True)
class Workspace:
    root: Path
    # Its name among the project's Rust environments (block_environments.py, ADR-0040).
    environment: str = 'default'
    # The project it belongs to, when known.
    repo_path: Optional[str] = None

    @property
    def cargo_toml(self) -> Path:
        return self.root / 'Cargo.toml'

    @property
    def cargo_lock(self) -> Path:
        return self.root / 'Cargo.lock'

    @property
    def toolchain_toml(self) -> Path:
        return self.root / 'rust-toolchain.toml'

    @property
    def generated(self) -> Path:
        return self.root / '.mage'

    @property
    def sdk(self) -> Path:
        return self.generated / 'sdk'

    def block_dir(self, crate: str) -> Path:
        return self.generated / 'blocks' / crate


def workspace_root(repo_path: str, environment: Optional[str] = None) -> Path:
    """The workspace of a Rust environment: `default` is <project>/rust (or
    MAGE_RUST_PROJECT_DIR), others are rust_environments/<name>."""
    from mage_ai.data_preparation import block_environments

    environment = block_environments.normalized(environment)
    if environment != block_environments.DEFAULT:
        return block_environments.folder(repo_path, 'rust', environment)
    override = os.getenv('MAGE_RUST_PROJECT_DIR')
    if override:
        return Path(override)
    return Path(repo_path) / 'rust'


def of_environment(repo_path: str, environment: Optional[str] = None) -> Workspace:
    from mage_ai.data_preparation import block_environments

    environment = block_environments.normalized(environment)
    return Workspace(workspace_root(repo_path, environment), environment, str(repo_path))


def target_dir() -> Path:
    """Compiled dependencies and blocks, shared by the projects on this machine."""
    override = os.getenv('MAGE_RUST_TARGET_DIR')
    if override:
        return Path(override)
    cache = os.getenv('XDG_CACHE_HOME') or os.path.join(os.path.expanduser('~'), '.cache')
    return Path(cache) / 'mage' / 'rust' / 'target'


def _write_if_changed(path: Path, text: str) -> bool:
    """Writes text unless the file holds it already; cargo rebuilds what changed on disk."""
    try:
        if path.read_text(encoding='utf-8') == text:
            return False
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f'.{path.name}.{os.getpid()}.{threading.get_ident()}.tmp')
    temporary.write_text(text, encoding='utf-8')
    os.replace(temporary, path)
    return True


@contextmanager
def _locked(workspace: Workspace) -> Iterator[None]:
    """
    One thread at a time, of any process, sets up the workspace. Two Rust blocks that
    started together in a new project both copied the SDK into the same temporary folder,
    and one failed with FileNotFoundError (F-25). A folder that takes no lock (read-only, or
    a file system without locks) is used without one.
    """
    handle = None
    try:
        import fcntl

        workspace.generated.mkdir(parents=True, exist_ok=True)
        handle = open(workspace.generated / '.lock', 'a', encoding='utf-8')
        # Each open file has its own lock, so this also holds between threads.
        fcntl.flock(handle, fcntl.LOCK_EX)
    except (ImportError, OSError):
        pass
    try:
        yield
    finally:
        if handle is not None:
            handle.close()


def init(repo_path: str, environment: Optional[str] = None) -> Workspace:
    """Creates a Rust environment of the project (the default one unless named); existing
    files are kept."""
    workspace = of_environment(repo_path, environment)
    workspace.root.mkdir(parents=True, exist_ok=True)
    with _locked(workspace):
        for path, text in (
            (workspace.cargo_toml, CARGO_TOML),
            (workspace.toolchain_toml, TOOLCHAIN_TOML),
            (workspace.root / '.gitignore', GITIGNORE),
        ):
            if not path.exists():
                path.write_text(text, encoding='utf-8')
        ensure_patches(workspace.cargo_toml)
        if not workspace.cargo_lock.exists() and (SDK_SOURCE / 'Cargo.lock').exists():
            # The versions the SDK is tested with, which the Docker image compiles in
            # advance: a new project then reuses those compiled crates.
            shutil.copyfile(SDK_SOURCE / 'Cargo.lock', workspace.cargo_lock)
        _copy_sdk(workspace, sdk_digest())
    return workspace


def _sdk_files() -> List[Path]:
    """The SDK's source files, without build output: a checkout's target/ holds gigabytes."""
    files = []
    for directory, subdirectories, names in os.walk(SDK_SOURCE):
        subdirectories[:] = [name for name in subdirectories if name not in _SKIP]
        files.extend(
            Path(directory, name) for name in names
            if name not in _SKIP and name != 'Cargo.lock'
        )
    return sorted(files)


# (size and modification time of each SDK file, their digest): every Rust block run asks
# for the digest, and the files only change when Mage is upgraded or edited.
_sdk_digest_cache: Optional[Tuple[Tuple, str]] = None
# How old the SDK files must be before their sizes and modification times identify their
# content. ext4 records times at the kernel tick, so a file written twice within a few
# milliseconds keeps its size and time.
SDK_SETTLE_NS = 2_000_000_000


def sdk_digest() -> str:
    global _sdk_digest_cache

    files = _sdk_files()
    stats = [path.stat() for path in files]
    fingerprint = tuple(
        (str(path), stat.st_size, stat.st_mtime_ns) for path, stat in zip(files, stats)
    )
    cached = _sdk_digest_cache
    if cached is not None and cached[0] == fingerprint:
        return cached[1]
    digest = hashlib.sha256()
    for path in files:
        digest.update(path.relative_to(SDK_SOURCE).as_posix().encode())
        digest.update(b'\0')
        digest.update(path.read_bytes())
    newest = max((stat.st_mtime_ns for stat in stats), default=0)
    settled = time.time_ns() - newest > SDK_SETTLE_NS
    _sdk_digest_cache = (fingerprint, digest.hexdigest()) if settled else None
    return digest.hexdigest()


def sync_sdk(workspace: Workspace) -> str:
    """Copies Mage's block runtime into the workspace when it changed; returns its digest."""
    digest = sdk_digest()
    if not _has_sdk(workspace, digest):
        with _locked(workspace):
            _copy_sdk(workspace, digest)
    return digest


def _has_sdk(workspace: Workspace, digest: str) -> bool:
    try:
        return (workspace.sdk / '.digest').read_text(encoding='utf-8').strip() == digest
    except OSError:
        return False


def _copy_sdk(workspace: Workspace, digest: str) -> None:
    """Under the lock: another thread may have copied it while this one waited."""
    if _has_sdk(workspace, digest):
        return
    workspace.generated.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix='.sdk.', suffix='.tmp', dir=workspace.generated))
    shutil.rmtree(staging)
    # New files with today's times: Cargo rebuilds the SDK only for a source newer than its
    # last build, and an SDK installed with older times (uv links files from its cache; an
    # image keeps its build's times) left blocks built on the old one.
    copy_tree_as_new(
        SDK_SOURCE, staging, skip=(*_SKIP, 'Cargo.lock', 'rust-toolchain.toml', '.gitignore'),
    )
    (staging / '.digest').write_text(digest, encoding='utf-8')
    previous = staging.with_suffix('.old')
    if workspace.sdk.exists():
        os.replace(workspace.sdk, previous)
    os.replace(staging, workspace.sdk)
    shutil.rmtree(previous, ignore_errors=True)


def dependencies(workspace: Workspace) -> List[str]:
    """The crates under [workspace.dependencies], which every block depends on."""
    try:
        manifest = tomllib.loads(workspace.cargo_toml.read_text(encoding='utf-8'))
    except tomllib.TOMLDecodeError as error:
        raise RustWorkspaceError(f'{workspace.cargo_toml} is not valid TOML: {error}') from error
    names = list((manifest.get('workspace') or {}).get('dependencies') or {})
    if 'mage-block' not in names:
        raise RustWorkspaceError(
            f'{workspace.cargo_toml} must list mage-block under [workspace.dependencies]: '
            'mage-block = { path = ".mage/sdk" }',
        )
    return names


def crate_name(block_uuid: str, environment: Optional[str] = None) -> str:
    """
    A block's crate. Block uuids that differ only in punctuation get different crates, and
    so does a block in another environment than `default`: every environment builds into
    the shared target directory, where a binary's path is its crate's name.
    """
    name = re.sub(r'[^a-z0-9_]', '_', block_uuid.lower()).strip('_') or 'block'
    hashed = block_uuid if environment in (None, 'default') else f'{environment}/{block_uuid}'
    suffix = hashlib.sha256(hashed.encode()).hexdigest()[:8]
    return f'block_{name[:48]}_{suffix}'


# The modules of MageML's crate that need one of its features, by the feature's name.
SDK_FEATURE_MODULES = (
    'clickhouse', 'duckdb', 'feast', 'llm', 'models', 'mongodb', 'mssql', 'mysql', 'onnx',
    'postgres', 'redis', 'storage',
)


def sdk_features(texts) -> List[str]:
    """
    The features of MageML's crate that code uses: `mage::storage::Storage` needs
    `storage`. A block's crate turns them on, so a template or a block that reads S3 builds
    without editing the project's Cargo.toml.
    """
    found = set()
    for text in texts:
        for match in re.finditer(r'\bmage::(\w+)', text):
            found.add(match.group(1))
        for match in re.finditer(r'\bmage::\{([^}]*)\}', text):
            found.update(part.strip().split('::')[0] for part in match.group(1).split(','))
    return sorted((found | features_for_every_block()) & set(SDK_FEATURE_MODULES))


def features_for_every_block() -> set:
    """
    MAGE_RUST_FEATURES (comma-separated): features of MageML's crate on for every block, as
    listing them in the project's Cargo.toml does. CI sets the same list in every job, so
    every project builds Polars and the crate's dependencies with one set of features, and
    one cached build serves them all.
    """
    listed = os.getenv('MAGE_RUST_FEATURES') or ''
    return {f.strip() for f in listed.split(',') if f.strip()}


def block_manifest(crate: str, crates: List[str], features: Optional[List[str]] = None) -> str:
    lines = [
        '# Generated by Mage; edit the project\'s Cargo.toml instead.',
        '[package]',
        f'name = "{crate}"',
        'version = "0.0.0"',
        'edition = "2024"',
        'publish = false',
        '',
        '[[bin]]',
        f'name = "{crate}"',
        'path = "src/main.rs"',
        '',
        '[dependencies]',
    ]
    for name in crates:
        if name == 'mage-block' and features:
            listed = ', '.join(f'"{feature}"' for feature in features)
            lines.append(f'{name} = {{ workspace = true, features = [{listed}] }}')
        else:
            lines.append(f'{name} = {{ workspace = true }}')
    lines += [
        '',
        '[lints.rust]',
        # Helpers that a block defines and does not use yet are not worth a warning.
        'dead_code = "allow"',
        '',
    ]
    return '\n'.join(lines)


def write_block_crate(
    workspace: Workspace,
    crate: str,
    files: Dict[str, str],
    crates: Optional[List[str]] = None,
) -> Path:
    """Writes the block's crate: its manifest and the files of src/, by name."""
    directory = workspace.block_dir(crate)
    manifest = block_manifest(
        crate, crates or dependencies(workspace), sdk_features(files.values()),
    )
    if not directory.exists():
        # Whole at once: cargo reads every folder of blocks/, so a build that ran while
        # another block's crate had no Cargo.toml yet failed.
        directory.parent.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix='.crate.', dir=workspace.generated))
        (staging / 'src').mkdir()
        (staging / 'Cargo.toml').write_text(manifest, encoding='utf-8')
        for name, text in files.items():
            (staging / 'src' / name).write_text(text, encoding='utf-8')
        staging.chmod(0o755)
        try:
            os.rename(staging, directory)
        except OSError:
            # Another thread wrote it meanwhile.
            shutil.rmtree(staging, ignore_errors=True)
    _write_if_changed(directory / 'Cargo.toml', manifest)
    for name, text in files.items():
        _write_if_changed(directory / 'src' / name, text)
    try:
        os.utime(directory)
    except OSError:
        pass
    return directory


# A generated crate no build asked for in this long is of a block that is gone or renamed.
UNUSED_CRATE_DAYS = 30


def remove_stale_crates(workspace: Workspace) -> List[str]:
    """
    Removes the generated crates that name a dependency the project's Cargo.toml no longer
    lists, and those unused for UNUSED_CRATE_DAYS; returns their names. cargo reads every
    crate of the workspace, so after a crate was removed from Cargo.toml, the folder of a
    block that ran before stopped every other block from building (F-11). A block that still
    exists writes its crate again when it runs.
    """
    listed = set(dependencies(workspace))
    oldest = time.time() - UNUSED_CRATE_DAYS * 86400
    removed = []
    for directory in (workspace.generated / 'blocks').glob('*'):
        if not directory.is_dir():
            continue
        try:
            manifest = tomllib.loads((directory / 'Cargo.toml').read_text(encoding='utf-8'))
            stale = not listed.issuperset(manifest.get('dependencies') or {}) \
                or directory.stat().st_mtime < oldest
        except (OSError, tomllib.TOMLDecodeError):
            stale = True
        if stale:
            shutil.rmtree(directory, ignore_errors=True)
            removed.append(directory.name)
    return removed


def digest_files(paths: List[Path], extra: Dict[str, str]) -> str:
    digest = hashlib.sha256()
    for path in paths:
        digest.update(str(path.name).encode())
        digest.update(b'\0')
        digest.update(path.read_bytes() if path.exists() else b'<missing>')
    for key in sorted(extra):
        digest.update(f'{key}={extra[key]}'.encode())
        digest.update(b'\0')
    return digest.hexdigest()
