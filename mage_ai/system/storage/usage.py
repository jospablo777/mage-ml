"""
What MageML keeps on this machine, how much room each part takes, and what can go.

Areas:
- Rust block builds: the Cargo target folder the projects share (MAGE_RUST_TARGET_DIR,
  ~/.cache/mage/rust/target). Each block's crate is a group of files (its program, its
  compiled crate, fingerprints); a group not built for --older-than days can go, and is
  built again if its block runs. Incremental data can always go. The dependencies the
  blocks share go only with --all: every block then builds them again.
- Rust block programs: the programs blocks run (rust/bin), which MageML already keeps
  within MAGE_RUST_BINARY_CACHE_MB; shown, not cleaned here.
- Block environments: the Python environments of workers (~/.cache/mage/environments).
  One whose worker definition folder is gone can go; nothing else can use it.
- The project's engine folders (.mage/run, triggers, dev, dev-exec, build, deploy): each
  run's or build's folder not touched for --older-than days.
- The project's block outputs: as `mage clean-cached-variables` removes them.
- The project's run records (.run_records): manifests past the retention
  (MAGE_RUN_RECORDS_RETENTION_DAYS, 30 days), then what no remaining manifest refers to.

Nothing a running build, run or worker holds is removed: Cargo's lock of a profile, a
trigger slot's lock, an environment's lock are tried first.
"""
import fcntl
import json
import os
import shutil
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

DAY = 86400
# The project's engine folders, with what each holds.
PROJECT_FOLDERS = (
    ('run', 'Runs on the engine (mage run, local runs)'),
    ('triggers', 'Triggered streaming runs'),
    ('dev', 'Streams run from the editor'),
    ('dev-exec', 'Development runs on the engine'),
    ('build', 'Service builds'),
    ('deploy', 'Deploys'),
)


@dataclass
class Item:
    name: str
    paths: List[str]
    bytes: int
    files: int
    last_used: Optional[float]
    removable: bool
    reason: str
    # The lock files of the build, run or environment the item belongs to: clean takes them
    # before removing anything and holds them until it is done. Not in the API's answer.
    locks: List[str] = field(default_factory=list)


@dataclass
class Area:
    key: str
    title: str
    path: str
    items: List[Item] = field(default_factory=list)
    note: str = ''

    @property
    def bytes(self) -> int:
        return sum(i.bytes for i in self.items)

    @property
    def removable_bytes(self) -> int:
        return sum(i.bytes for i in self.items if i.removable)

    @property
    def shown_path(self) -> str:
        """The path as people read it: ~ for the home folder."""
        home = os.path.expanduser('~')
        return '~' + self.path[len(home):] if self.path.startswith(home + os.sep) else self.path

    def to_dict(self) -> Dict:
        return dict(key=self.key, title=self.title, path=self.path,
                    shown_path=self.shown_path, note=self.note,
                    bytes=self.bytes, removable_bytes=self.removable_bytes,
                    items=[{k: v for k, v in asdict(i).items() if k != 'locks'}
                           for i in self.items])


def _walk(path: str) -> Tuple[int, int, float]:
    """Bytes on disk, files and the newest modification time under a path. Strings and the
    directory entries' types, not Path objects and a stat per folder: 297,000 files of the
    environments in 4.4 s instead of 5.5 s, 2.3 s on 8 threads (measured 2026-12-04)."""
    try:
        top = os.lstat(path)
    except OSError:
        return 0, 0, 0.0
    if not os.path.isdir(path) or os.path.islink(path):
        return (getattr(top, 'st_blocks', 0) * 512 or top.st_size), 1, top.st_mtime
    # Files' times only: a folder's changes when an entry is added or removed, not used.
    newest = 0.0
    total = files = 0
    stack = [path]
    while stack:
        try:
            entries = os.scandir(stack.pop())
        except OSError:
            continue
        with entries:
            for entry in entries:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                        continue
                    stat = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                files += 1
                total += getattr(stat, 'st_blocks', 0) * 512 or stat.st_size
                if stat.st_mtime > newest:
                    newest = stat.st_mtime
    return total, files, newest or top.st_mtime


def _held(lock_file: Path) -> bool:
    """Whether another process holds the lock (flock) on the file."""
    try:
        with open(lock_file, 'a', encoding='utf-8') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(handle, fcntl.LOCK_UN)
    except OSError:
        return False
    return False


def _age(last_used: Optional[float], now: float) -> str:
    if not last_used:
        return 'never used'
    days = int((now - last_used) // DAY)
    return 'used today' if days == 0 else f'unused for {days} day{"s" if days != 1 else ""}'


def _measured(specs: List[Tuple[str, List[Path]]]) -> List[Item]:
    """Items of (name, paths), their sizes and dates measured on a few threads."""
    from concurrent.futures import ThreadPoolExecutor

    every = sorted({str(p) for _, paths in specs for p in paths})
    with ThreadPoolExecutor(max_workers=min(8, (os.cpu_count() or 2))) as pool:
        sizes = dict(zip(every, pool.map(_walk, every)))
    items = []
    for name, paths in specs:
        found = [str(p) for p in paths if sizes.get(str(p), (0, 0, 0.0))[1] or Path(p).exists()]
        total = sum(sizes[p][0] for p in found)
        files = sum(sizes[p][1] for p in found)
        newest = max((sizes[p][2] for p in found), default=0.0)
        items.append(Item(name=name, paths=found, bytes=total, files=files,
                          last_used=newest or None, removable=False, reason=''))
    return items


def rust_builds(target: Path, older_than_days: float, everything: bool, now: float) -> Area:
    area = Area('rust_builds', 'Rust block builds', str(target),
                note='Shared by the projects on this machine.')
    if not target.is_dir():
        return area
    specs, kinds = [], []
    for profile in sorted(p for p in target.iterdir() if p.is_dir() and p.name != 'tmp'):
        busy = (profile / '.cargo-lock').exists() and _held(profile / '.cargo-lock')
        groups: Dict[str, List[Path]] = {}
        rest: List[Path] = []
        for entry in profile.iterdir():
            name = entry.name
            if name in ('.cargo-lock', 'incremental'):
                continue
            if name in ('deps', '.fingerprint', 'build') and entry.is_dir():
                for inner in entry.iterdir():
                    crate = inner.name.split('-', 1)[0].split('.', 1)[0]
                    crate = crate[3:] if crate.startswith('libblock_') else crate
                    (groups.setdefault(crate, []) if crate.startswith('block_')
                     else rest).append(inner)
                continue
            crate = name.split('.', 1)[0]
            (groups.setdefault(crate, []) if crate.startswith('block_') else rest).append(entry)
        lock = str(profile / '.cargo-lock')
        for crate, paths in sorted(groups.items()):
            specs.append((f'{profile.name}/{crate}', paths))
            kinds.append(('block', busy, lock))
        if (profile / 'incremental').exists():
            specs.append((f'{profile.name}/incremental', [profile / 'incremental']))
            kinds.append(('incremental', busy, lock))
        if rest:
            specs.append((f'{profile.name}/dependencies', rest))
            kinds.append(('dependencies', busy, lock))
    for item, (kind, busy, lock) in zip(_measured(specs), kinds):
        item.locks = [lock]
        if busy:
            item.reason = 'a build is running'
        elif kind == 'incremental':
            item.removable, item.reason = True, 'incremental build data, rebuilt as needed'
        elif kind == 'dependencies':
            item.removable = everything
            item.reason = 'shared dependencies' + ('' if everything else ', kept without --all')
        else:
            stale = (item.last_used is not None
                     and now - item.last_used > older_than_days * DAY)
            item.removable = stale or everything
            item.reason = _age(item.last_used, now) + ('' if stale or everything else ', kept')
        area.items.append(item)
    return area


def rust_programs(directory: Path, now: float) -> Area:
    area = Area('rust_programs', 'Rust block programs', str(directory),
                note='Kept within MAGE_RUST_BINARY_CACHE_MB by MageML itself.')
    if directory.is_dir():
        [item] = _measured([('cached programs', [directory])])
        item.reason = 'managed by MageML'
        area.items.append(item)
    return area


def environments(directory: Path, now: float) -> Area:
    area = Area('environments', 'Block environments', str(directory),
                note='One whose worker definition is gone can go; the others are in use.')
    if not directory.is_dir():
        return area
    folders = sorted(p for p in directory.iterdir() if p.is_dir())
    for env, item in zip(folders, _measured([(p.name, [p]) for p in folders])):
        lock = directory / f'{env.name[:24]}.lock'
        busy = lock.exists() and _held(lock)
        item.locks = [str(lock)]
        try:
            recorded = json.loads((env / 'mage-environment.json').read_text(encoding='utf-8'))
        except (OSError, ValueError):
            recorded = None
        if recorded is None:
            stale = item.last_used is not None and now - item.last_used > DAY
            item.removable = stale and not busy
            item.reason = 'left unfinished' if stale and not busy else 'being prepared'
        else:
            source = recorded.get('source') or ''
            gone = bool(source) and not Path(source).exists()
            item.name = recorded.get('worker') or env.name
            item.removable = gone and not busy
            item.reason = ('being prepared' if busy else
                           f'its definition {Path(source).name} is gone' if gone
                           else 'in use')
        area.items.append(item)
    return area


def project_folders(project: Path, older_than_days: float, now: float) -> List[Area]:
    areas = []
    for name, title in PROJECT_FOLDERS:
        folder = project / '.mage' / name
        area = Area(f'project_{name.replace("-", "_")}', title, str(folder))
        area.note = f'{project.name}/.mage/{name}'
        children: List[Path] = []
        if folder.is_dir():
            for entry in sorted(folder.iterdir()):
                # Triggered runs: <pipeline>/<slot>, each slot with its own lock.
                if name in ('triggers', 'dev-exec') and entry.is_dir():
                    children += sorted(p for p in entry.iterdir() if p.is_dir()) or [entry]
                else:
                    children.append(entry)
        specs = [(str(c.relative_to(folder)), [c]) for c in children]
        for child, item in zip(children, _measured(specs)):
            locks = [*child.glob('lock'), *child.glob('*.lock')] if child.is_dir() else []
            busy = any(_held(lock) for lock in locks)
            item.locks = [str(lock) for lock in locks]
            stale = item.last_used is not None and now - item.last_used > older_than_days * DAY
            item.removable = stale and not busy
            item.reason = 'in use' if busy else _age(item.last_used, now) + (
                '' if stale else ', kept')
            area.items.append(item)
        areas.append(area)
    return areas


def _clean_outputs(project: Path, older_than_days: float, dry_run: bool) -> Dict:
    """clean_variables for the project, its line per folder kept out of the output."""
    import contextlib
    import io

    from mage_ai.data_preparation.variable_manager import clean_variables
    from mage_ai.settings.repo import set_repo_path

    set_repo_path(str(project))
    with contextlib.redirect_stdout(io.StringIO()):
        return clean_variables(older_than=f'{int(older_than_days)}d', dry_run=dry_run)


def block_outputs(project: Path, older_than_days: float) -> Area:
    """The project's stored block outputs, as clean-cached-variables sees them (they may be
    in object storage: they are counted and removed by it, not walked here)."""
    area = Area('block_outputs', 'Block outputs', str(project),
                note='As mage clean-cached-variables removes them.')
    try:
        report = _clean_outputs(project, older_than_days, dry_run=True)
        from mage_ai.settings.repo import get_variables_dir

        # Where they are: the variables folder, local or in object storage.
        area.path = str(get_variables_dir())
    except Exception as error:  # noqa: BLE001 - a project without outputs, or unreadable
        area.note = f'Not read: {error}'
        return area
    if report.get('removed'):
        area.items.append(Item(
            name=f'{len(report["removed"])} output folders', paths=list(report['removed']),
            bytes=report.get('bytes_removed') or 0, files=0, last_used=None,
            removable=True, reason=f'older than {int(older_than_days)} days'))
    if report.get('kept'):
        area.items.append(Item(
            name=f'{len(report["kept"])} newer output folders', paths=[],
            bytes=report.get('bytes_kept') or 0, files=0, last_used=None,
            removable=False, reason='kept'))
    return area


def run_records(project: Path) -> Area:
    """The project's run records: kept for the retention, not --older-than, since mage
    reproduce and run-diff read them (I-1094)."""
    from mage_ai.orchestration import run_records as records

    area = Area('run_records', 'Run records', str(project))
    try:
        from mage_ai.settings.repo import get_variables_dir, set_repo_path

        set_repo_path(str(project))
        root = os.path.join(str(get_variables_dir()), records.RECORDS_FOLDER)
    except Exception as error:  # noqa: BLE001 - a project without a variables folder
        area.note = f'Not read: {error}'
        return area
    area.path = root
    days = records.retention_days()
    if days is None:
        area.note = f'Kept forever ({records.RETENTION_ENV} is 0 or off).'
        days_shown = None
    else:
        days_shown = days
        area.note = f'Kept {days:g} days ({records.RETENTION_ENV}); mage reproduce and ' \
                    'run-diff read them.'
    if '://' in root:
        area.note = 'In object storage: remove old records with the bucket\'s lifecycle rules.'
        return area
    if not os.path.isdir(root):
        return area
    total, files, last = _walk(root)
    if days_shown is not None:
        report = records.prune(root, days_shown, dry_run=True)
        gone = report.get('bytes') or 0
        if gone:
            area.items.append(Item(
                name=f'{report["manifests"]} manifests past the retention, and what only they '
                     f'used', paths=[root], bytes=gone, files=0, last_used=None, removable=True,
                reason=f'older than {days_shown:g} days'))
        total -= gone
    area.items.append(Item(name='records kept', paths=[], bytes=max(total, 0), files=files,
                           last_used=last, removable=False, reason='within the retention'))
    return area


def scan(project: Optional[str] = None, older_than_days: float = 14,
         everything: bool = False) -> List[Area]:
    """Every area, with what is in it and what can go."""
    from mage_ai.data_preparation.environments.base import environments_dir
    from mage_ai.data_preparation.models.block.rust.build import binary_cache_dir
    from mage_ai.data_preparation.models.block.rust.workspace import target_dir

    now = time.time()
    areas = [
        rust_builds(target_dir(), older_than_days, everything, now),
        rust_programs(binary_cache_dir(), now),
        environments(environments_dir(), now),
    ]
    if project:
        root = Path(project).resolve()
        areas += project_folders(root, older_than_days, now)
        areas.append(block_outputs(root, older_than_days))
        areas.append(run_records(root))
    return areas


def clean(areas: List[Area], only: Optional[Iterable[str]] = None, dry_run: bool = False,
          project: Optional[str] = None, older_than_days: float = 14) -> Dict:
    """Removes the removable items of the areas (or of `only`); returns what went."""
    wanted = set(only or [a.key for a in areas])
    removed, errors, freed = [], [], 0
    for area in areas:
        if area.key not in wanted:
            continue
        if area.key == 'run_records':
            from mage_ai.orchestration import run_records as records

            gone = [i for i in area.items if i.removable]
            if gone and not dry_run:
                report = records.prune(area.path, records.retention_days())
                if report.get('skipped'):
                    errors.append(f'run records: {report["skipped"]}')
                    continue
            for item in gone:
                removed.append(dict(area=area.key, name=item.name, bytes=item.bytes))
                freed += item.bytes
            continue
        if area.key == 'block_outputs':
            outputs = [i for i in area.items if i.removable]
            if outputs and project and not dry_run:
                report = _clean_outputs(Path(project).resolve(), older_than_days, False)
                errors += report.get('errors') or []
            for item in outputs:
                removed.append(dict(area=area.key, name=item.name, bytes=item.bytes))
                freed += item.bytes
            continue
        for item in area.items:
            if not item.removable:
                continue
            if not dry_run:
                # The item's locks, taken without waiting and held while it goes: a build,
                # run or environment preparation that started after the look keeps its files.
                held = _take_locks(item.locks)
                if held is None:
                    errors.append(f'{item.name}: in use now, kept')
                    continue
                failed = False
                try:
                    failed = _remove(area.key, item.paths, errors)
                finally:
                    _release_locks(held)
                if failed:
                    continue
            removed.append(dict(area=area.key, name=item.name, bytes=item.bytes))
            freed += item.bytes
    return dict(removed=removed, errors=errors, bytes_freed=freed, dry_run=dry_run)


def _take_locks(locks: List[str]):
    """Each lock file's exclusive lock, or None (nothing held) when one is taken."""
    handles = []
    for lock in locks:
        try:
            handle = open(lock, 'a', encoding='utf-8')
        except OSError:
            continue
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            _release_locks(handles)
            return None
        handles.append(handle)
    return handles


def _release_locks(handles) -> None:
    for handle in handles:
        try:
            fcntl.flock(handle, fcntl.LOCK_UN)
        finally:
            handle.close()


def _remove(area_key: str, paths: List[str], errors: List[str]) -> bool:
    """Removes the paths; whether one failed."""
    failed = False
    for path in map(Path, paths):
        try:
            # An environment's marker first: one removed halfway is never used.
            marker = path / 'mage-environment.json'
            if area_key == 'environments' and marker.exists():
                marker.unlink()
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink(missing_ok=True)
        except OSError as error:
            errors.append(f'{path}: {error}')
            failed = True
    return failed


def format_bytes(size: int) -> str:
    for unit in ('B', 'KB', 'MB', 'GB', 'TB'):
        if size < 1024 or unit == 'TB':
            return f'{size:.0f} {unit}' if unit == 'B' else f'{size:.1f} {unit}'
        size /= 1024
    return f'{size:.1f} TB'


# The Rust build folder's cap: past it, the oldest block builds go after a build.
TARGET_MAX_GB_ENV = 'MAGE_RUST_TARGET_MAX_GB'
TARGET_MAX_GB_DEFAULT = 30
# How often a build looks at the folder's size (walking it takes seconds).
TRIM_EVERY_SECONDS = 6 * 3600
TRIM_MARKER = '.mage-trimmed'


def target_cap_bytes() -> Optional[int]:
    """The cap in bytes; None when MAGE_RUST_TARGET_MAX_GB is 0 (no cap)."""
    try:
        gigabytes = float(os.getenv(TARGET_MAX_GB_ENV) or TARGET_MAX_GB_DEFAULT)
    except ValueError:
        gigabytes = TARGET_MAX_GB_DEFAULT
    return int(gigabytes * (1 << 30)) if gigabytes > 0 else None


def trim_rust_builds(target: Path, max_bytes: int, keep_days: float = 7,
                     now: Optional[float] = None) -> Dict:
    """
    Brings the build folder under max_bytes: incremental data first, then the block builds
    least recently built, never one built within keep_days nor one a running build holds;
    nothing when the shared dependencies alone are over it.
    The dependencies blocks share stay: removing them would rebuild every block. Without a
    cap the folder grew by every block ever built (70 GB on a developer's machine).
    """
    now = now or time.time()
    area = rust_builds(target, keep_days, False, now)
    over = area.bytes - max_bytes
    shared = sum(i.bytes for i in area.items if i.name.endswith('/dependencies'))
    # Dependencies alone over the cap: removing blocks cannot bring the folder under it,
    # and would only make every block build again (mage storage clean --all frees them).
    if over <= 0 or shared >= max_bytes:
        return dict(removed=[], errors=[], bytes_freed=0, dry_run=False)
    incremental = [i for i in area.items if i.name.endswith('/incremental') and i.removable]
    blocks = sorted((i for i in area.items if i.removable and i not in incremental),
                    key=lambda i: i.last_used or 0)
    chosen, freed = [], 0
    for item in incremental + blocks:
        if freed >= over:
            break
        chosen.append(item)
        freed += item.bytes
    for item in area.items:
        item.removable = item in chosen
    return clean([area])


def trim_after_build(target: Path) -> None:
    """After a block build, at most every TRIM_EVERY_SECONDS, in a thread of its own: keeps
    the build folder within its cap without making the build wait."""
    cap = target_cap_bytes()
    marker = target / TRIM_MARKER
    if cap is None:
        return
    try:
        if time.time() - marker.stat().st_mtime < TRIM_EVERY_SECONDS:
            return
    except OSError:
        pass
    try:
        marker.touch()
    except OSError:
        return

    def run():
        try:
            trim_rust_builds(target, cap)
        except Exception:  # noqa: BLE001 - trimming never fails a build
            pass

    import threading

    threading.Thread(target=run, name='mage-trim-rust-builds', daemon=True).start()
