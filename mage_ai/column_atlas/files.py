"""
Data files of the project as Column Atlas sources (F1, DATA_FILES.md): the file tree opens a
CSV or Parquet file as a table with column summaries over the whole file.

A file source is {"file_path": "<path as the file tree sends it>"}, resolved as the file
editor resolves it (file_contents), then checked: its real path inside the project, a
regular file, a known extension. Parquet and Arrow IPC files are read as they are. Text
formats (CSV, TSV, JSON lines) are converted once to Parquet by the Rust engine, in a
process of their own (memory limit and deadline), into a cache outside the project:

    <MAGE_DATA_DIR>/column_atlas/files/<hash of the real path>-<size>-<mtime_ns>.parquet

A changed file has a new name, so it converts again; the older one is deleted. While a
file converts, metadata answers {"state": "reading"} at once and the browser asks again.

Settings:
- MAGE_COLUMN_ATLAS_FILE_CACHE_DIR: the cache folder.
- MAGE_COLUMN_ATLAS_FILE_CACHE_MB: its budget (4096); least recently used out.
- MAGE_COLUMN_ATLAS_CONVERT_TIMEOUT_SECONDS: deadline of one conversion (600).
"""
import hashlib
import json
import os
import shutil
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

from mage_ai.column_atlas.errors import (
    AtlasError,
    AtlasInvalidRequest,
    AtlasUnavailable,
)
from mage_ai.column_atlas.sources import ResolvedSource

DIRECT = ('.parquet', '.pq', '.arrow', '.ipc', '.feather')
TEXT = ('.csv', '.tsv', '.tab', '.jsonl', '.ndjson', '.json')
COMPRESSED = tuple(f'{text}{suffix}' for text in TEXT
                   for suffix in ('.gz', '.gzip', '.zst', '.zstd'))
WORKBOOKS = ('.xlsx', '.xlsm', '.xlsb', '.xls', '.ods')
CONVERTED = TEXT + COMPRESSED + WORKBOOKS
EXTENSIONS = DIRECT + CONVERTED
MAX_PATH_CHARS = 1024
# Failures of the machine (deadline, memory) are tried again after this; a file that cannot
# be read keeps its error until it changes.
RETRY_SECONDS = 60
# Copies (and their notes, errors and locks) unused this long are deleted.
IDLE_DAYS = 14


class AtlasReading(AtlasError):
    """The file is being converted; ask again."""

    status = 409

    def __init__(self, seconds: float, size: int):
        super().__init__('The file is still being read; try again in a moment')
        self.seconds = seconds
        self.size = size

    def result(self) -> Dict[str, Any]:
        return dict(state='reading', seconds=round(self.seconds, 1), bytes=self.size)


@dataclass(frozen=True)
class FileSource:
    file_path: str

    @property
    def key(self) -> str:
        return f'file|{self.file_path}'


def is_file_source(payload: Any) -> bool:
    return isinstance(payload, dict) and 'file_path' in payload


def is_data_file(path: str) -> bool:
    return str(path).lower().endswith(EXTENSIONS)


def is_folder_path(path: str) -> bool:
    """A folder source: its path ends with a slash (the file tree sends it so)."""
    return str(path).endswith('/')


def parquet_files(folder: str):
    """The folder's Parquet files, recursively, without hidden and marker files (_SUCCESS,
    .crc), as the engine reads a partitioned dataset."""
    for root, folders, names in os.walk(folder):
        folders[:] = sorted(f for f in folders if not f.startswith(('.', '_')))
        for name in sorted(names):
            if name.lower().endswith('.parquet') and not name.startswith(('.', '_')):
                yield os.path.join(root, name)


def parse_file_source(payload: Any) -> FileSource:
    path = payload.get('file_path') if isinstance(payload, dict) else None
    if not isinstance(path, str) or not path.strip() or len(path) > MAX_PATH_CHARS \
            or '\x00' in path:
        raise AtlasInvalidRequest('Invalid file path')
    if '..' in path.replace('\\', '/').split('/'):
        raise AtlasInvalidRequest('Invalid file path')
    if not is_data_file(path) and not is_folder_path(path):
        raise AtlasInvalidRequest(
            'Column Atlas opens Parquet, Arrow, CSV, TSV, JSON, JSON lines and Excel files, '
            'the text ones compressed with gzip or zstd, and folders of Parquet files',
        )
    return FileSource(file_path=path)


def source_dict(source: FileSource) -> Dict[str, Any]:
    return dict(file_path=source.file_path)


def _full_path(source: FileSource) -> str:
    """The file, as the file editor finds it, and only inside the project."""
    from mage_ai.data_preparation.models.file import ensure_file_is_in_project
    from mage_ai.settings.repo import get_repo_path
    from mage_ai.shared.path_fixer import add_absolute_path

    root = os.path.realpath(get_repo_path(root_project=True))
    missing = f'No file {source.file_path} in the project'
    try:
        candidate = add_absolute_path(source.file_path)
    except Exception:
        candidate = None
    if not candidate:
        raise AtlasUnavailable(missing)
    if not os.path.isabs(candidate):
        candidate = os.path.join(root, candidate)
    try:
        ensure_file_is_in_project(candidate)
    except Exception:
        raise AtlasUnavailable(missing)
    full = os.path.realpath(candidate)
    # Symlinks resolved: a link inside the project to a file outside it is refused.
    if os.path.commonpath([root, full]) != root:
        raise AtlasUnavailable(missing)
    if is_folder_path(source.file_path):
        if not os.path.isdir(full):
            raise AtlasUnavailable(missing)
        if next(parquet_files(full), None) is None:
            raise AtlasInvalidRequest('The folder holds no Parquet files')
        return full
    if not os.path.isfile(full):
        raise AtlasUnavailable(missing)
    if not is_data_file(full):
        raise AtlasInvalidRequest('The file is not a data file')
    return full


def resolve(source: FileSource) -> ResolvedSource:
    full = _full_path(source)
    if os.path.isdir(full):
        # The folder's generation: its files, their sizes and times; a new partition or a
        # rewritten file is a new table.
        files = [(path, os.stat(path)) for path in parquet_files(full)]
        size = sum(stat.st_size for _, stat in files)
        newest = max(stat.st_mtime_ns for _, stat in files)
        generation = f'folder-{len(files)}-{size}-{newest}'
        label = os.path.basename(source.file_path.rstrip('/'))
        return ResolvedSource(path=full, generation=generation, label=label, size=size)
    stat = os.stat(full)
    generation = f'{stat.st_ino}-{stat.st_size}-{stat.st_mtime_ns}'
    label = os.path.basename(source.file_path.rstrip('/'))
    if full.lower().endswith(DIRECT):
        return ResolvedSource(path=full, generation=generation, label=label,
                              size=stat.st_size)
    path, note = get_converter().ready(full, stat)
    return ResolvedSource(path=path, generation=generation, label=label, note=note,
                          size=stat.st_size)


def _note(answer: Dict[str, Any]) -> Optional[str]:
    """What the table shows above itself about the conversion, if anything."""
    notes = []
    if answer.get('as_text'):
        notes.append(f"Every column was read as text: {answer['as_text']}")
    sheets = answer.get('sheets') or []
    if len(sheets) > 1:
        notes.append(
            f"Sheet {answer.get('sheet')}, the first of {len(sheets)} ({', '.join(sheets)})")
    return '. '.join(notes) or None


def _int_setting(name: str, default: int) -> int:
    try:
        return int(os.getenv(name) or default)
    except ValueError:
        return default


def cache_dir() -> Path:
    configured = os.getenv('MAGE_COLUMN_ATLAS_FILE_CACHE_DIR')
    if configured:
        return Path(configured).expanduser()
    from mage_ai.settings.repo import get_data_dir

    return Path(os.path.expanduser(get_data_dir())).resolve() / 'column_atlas' / 'files'


def _convert_process(connection, source: str, target: str, threads: int,
                     memory_megabytes: int, max_plain_bytes: Optional[int] = None) -> None:
    """Runs in a process of its own: the engine's memory and a crash stay here."""
    os.environ['POLARS_MAX_THREADS'] = str(max(1, threads))
    if max_plain_bytes:
        # A compressed file decompresses to disk: no more than the cache holds.
        os.environ['MAGE_COLUMN_ATLAS_MAX_PLAIN_BYTES'] = str(max_plain_bytes)
    from mage_ai.column_atlas.worker import _limit_memory

    _limit_memory(memory_megabytes)
    try:
        from column_atlas_native import convert_text_table

        reply = ('ok', convert_text_table(source, target))
    except ValueError as error:
        reply = ('invalid', str(error))
    except MemoryError:
        reply = ('error', 'The conversion ran out of memory')
    except Exception as error:
        reply = ('error', str(error))
    try:
        connection.send(reply)
    except OSError:
        pass


class Converter:
    def __init__(self, folder: Path, budget_bytes: int, timeout_seconds: float,
                 memory_megabytes: int = 4096, threads: int = 2, target=None):
        """target replaces the conversion function, for tests."""
        self.folder = folder
        self.budget_bytes = budget_bytes
        self.timeout_seconds = timeout_seconds
        self.memory_megabytes = memory_megabytes
        self.threads = threads
        self.target = target or _convert_process
        self.lock = threading.Lock()
        self.jobs: Dict[str, float] = {}
        # name -> (when, message): failures of the machine, tried again after RETRY_SECONDS.
        self.recent_failures: Dict[str, tuple] = {}

    @staticmethod
    def name(full_path: str, stat: os.stat_result) -> str:
        digest = hashlib.sha256(full_path.encode('utf-8')).hexdigest()[:32]
        return f'{digest}-{stat.st_size}-{stat.st_mtime_ns}'

    def ready(self, full_path: str, stat: os.stat_result):
        """(the Parquet file, a note) when converted; raises AtlasReading meanwhile."""
        name = self.name(full_path, stat)
        target = self.folder / f'{name}.parquet'
        if target.is_file():
            try:
                os.utime(target)
            except OSError:
                pass
            note_file = self.folder / f'{name}.json'
            note = None
            if note_file.is_file():
                note = _note(json.loads(note_file.read_text(encoding='utf-8')))
            return str(target), note
        error_file = self.folder / f'{name}.error'
        if error_file.is_file():
            raise AtlasInvalidRequest(error_file.read_text(encoding='utf-8'))
        if stat.st_size > self.budget_bytes:
            raise AtlasInvalidRequest(
                f'The file is {stat.st_size // 2 ** 20} MB, more than the conversion cache '
                f'holds ({self.budget_bytes // 2 ** 20} MB); raise '
                'MAGE_COLUMN_ATLAS_FILE_CACHE_MB to open it',
            )
        now = time.monotonic()
        with self.lock:
            failure = self.recent_failures.get(name)
            if failure and now - failure[0] < RETRY_SECONDS:
                raise AtlasInvalidRequest(failure[1])
            started = self.jobs.get(name)
            if started is None:
                started = self.jobs[name] = now
                threading.Thread(
                    target=self._run, args=(full_path, name, stat.st_size),
                    daemon=True, name=f'column-atlas-convert-{name[:8]}',
                ).start()
        raise AtlasReading(now - started, stat.st_size)

    def _run(self, full_path: str, name: str, size: int) -> None:
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            with _FileLock(self.folder / f'{name}.lock'):
                if (self.folder / f'{name}.parquet').is_file():
                    return
                self._make_room(size)
                self._convert(full_path, name)
        except Exception as error:
            with self.lock:
                self.recent_failures[name] = (time.monotonic(), f'The file was not read: {error}')
        finally:
            # The lock file stays: removing it while another server waits on it would let
            # a third convert at the same time. _forget_older removes it with its file.
            with self.lock:
                self.jobs.pop(name, None)

    def _convert(self, full_path: str, name: str) -> None:
        import multiprocessing

        converting = self.folder / f'{name}.converting.parquet'
        context = multiprocessing.get_context('spawn')
        parent, child = context.Pipe()
        process = context.Process(
            target=self.target,
            args=(child, full_path, str(converting), self.threads, self.memory_megabytes,
                  self.budget_bytes),
            daemon=True, name='column-atlas-convert',
        )
        process.start()
        child.close()
        reply = None
        timed_out = False
        try:
            if parent.poll(self.timeout_seconds):
                reply = parent.recv()
            else:
                timed_out = True
        except (EOFError, OSError):
            reply = None
        finally:
            if process.is_alive():
                process.kill()
            process.join(5)
            parent.close()
        if reply is None:
            for leftover in (converting, Path(f'{converting}.partial'),
                             Path(f'{converting}.plain'), Path(f'{converting}.jsonl')):
                try:
                    os.unlink(leftover)
                except OSError:
                    pass
            # The conversion's own folder (column_atlas files.rs, I-1036).
            for folder in converting.parent.glob(f'{converting.name}.work-*'):
                shutil.rmtree(folder, ignore_errors=True)
            message = (
                f'Reading the file took longer than {int(self.timeout_seconds)} seconds; raise '
                'MAGE_COLUMN_ATLAS_CONVERT_TIMEOUT_SECONDS to open it'
                if timed_out else 'Reading the file stopped (out of memory or killed)'
            )
            with self.lock:
                self.recent_failures[name] = (time.monotonic(), message)
            return
        status, value = reply
        if status == 'invalid':
            # The file itself cannot be read: kept until it changes.
            (self.folder / f'{name}.error').write_text(
                f'The file could not be read: {value}', encoding='utf-8')
            return
        if status != 'ok':
            with self.lock:
                self.recent_failures[name] = (time.monotonic(), f'The file was not read: {value}')
            return
        answer = json.loads(value)
        kept = {key: answer[key] for key in ('as_text', 'sheet', 'sheets') if answer.get(key)}
        if _note(kept):
            (self.folder / f'{name}.json').write_text(json.dumps(kept), encoding='utf-8')
        os.replace(converting, self.folder / f'{name}.parquet')
        self._forget_older(name)

    def _forget_older(self, name: str) -> None:
        """Other generations of the same file: it changed, they are not read again."""
        digest = name.split('-', 1)[0]
        for path in self.folder.glob(f'{digest}-*'):
            if not path.name.startswith(name + '.'):
                try:
                    path.unlink()
                except OSError:
                    pass

    def _make_room(self, incoming: int) -> None:
        """Copies unused for IDLE_DAYS go (their files may be gone), then the least
        recently used until the new one fits. Each use touches a copy."""
        entries = []
        stale_before = time.time() - IDLE_DAYS * 86400
        for path in self.folder.iterdir():
            try:
                stat = path.stat()
            except OSError:
                continue
            if stat.st_mtime < stale_before and not path.name.endswith('.converting.parquet'):
                try:
                    path.unlink()
                except OSError:
                    pass
                continue
            if path.suffix == '.parquet' and not path.name.endswith('.converting.parquet'):
                entries.append((stat.st_mtime, stat.st_size, path))
        used = sum(size for _, size, _ in entries)
        for _, size, path in sorted(entries):
            if used + incoming <= self.budget_bytes:
                break
            stem = path.name[:-len('.parquet')]
            for related in (path, self.folder / f'{stem}.json'):
                try:
                    related.unlink()
                except OSError:
                    pass
            used -= size


class _FileLock:
    """One conversion of a file at a time, across server processes (POSIX)."""

    def __init__(self, path: Path):
        self.path = path
        self.handle = None

    def __enter__(self):
        self.handle = open(self.path, 'a+', encoding='utf-8')
        # A lock in use is never old enough for _make_room to delete.
        os.utime(self.path)
        try:
            import fcntl

            fcntl.flock(self.handle, fcntl.LOCK_EX)
        except ImportError:
            pass
        return self

    def __exit__(self, *args):
        try:
            import fcntl

            fcntl.flock(self.handle, fcntl.LOCK_UN)
        except ImportError:
            pass
        self.handle.close()


_converter: Optional[Converter] = None
_converter_lock = threading.Lock()


def get_converter() -> Converter:
    global _converter
    with _converter_lock:
        if _converter is None:
            _converter = Converter(
                cache_dir(),
                budget_bytes=max(1, _int_setting('MAGE_COLUMN_ATLAS_FILE_CACHE_MB', 4096))
                * 2 ** 20,
                timeout_seconds=max(
                    1, _int_setting('MAGE_COLUMN_ATLAS_CONVERT_TIMEOUT_SECONDS', 600)),
                memory_megabytes=_int_setting('MAGE_COLUMN_ATLAS_WORKER_MEMORY_MB', 4096),
                threads=max(1, _int_setting('MAGE_COLUMN_ATLAS_THREADS', 2)),
            )
        return _converter
