"""
The journal mode of the metadata database when it is SQLite. In WAL mode a read does not
wait for a writer's commit, which on slow storage held the lock long enough to fail reads
with `database is locked`. SQLite's WAL does not work on network file systems, so it is
used only where the database file is on a local one.
"""
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Iterator, Optional, Tuple

JOURNAL_MODE_ENV_VAR = 'MAGE_SQLITE_JOURNAL_MODE'
JOURNAL_MODES = ('delete', 'persist', 'truncate', 'wal')
LOCAL_FILE_SYSTEMS = frozenset({
    'apfs', 'bcachefs', 'btrfs', 'ext2', 'ext3', 'ext4', 'f2fs', 'hfs', 'jfs', 'overlay',
    'ramfs', 'reiserfs', 'tmpfs', 'xfs', 'zfs',
})
_MOUNTINFO = '/proc/self/mountinfo'
_OCTAL_ESCAPE = re.compile(r'\\([0-7]{3})')
_DARWIN_MOUNT = re.compile(r' on (?P<point>.+) \((?P<options>[^()]*)\)$')


def _unescape(field: str) -> str:
    return _OCTAL_ESCAPE.sub(lambda match: chr(int(match.group(1), 8)), field)


def _linux_mounts() -> Iterator[Tuple[str, bool]]:
    with open(_MOUNTINFO, encoding='utf-8', errors='replace') as mountinfo:
        for line in mountinfo:
            fields = line.split()
            if '-' not in fields:
                continue
            kind = fields[fields.index('-') + 1]
            yield _unescape(fields[4]), kind in LOCAL_FILE_SYSTEMS


def _darwin_mounts() -> Iterator[Tuple[str, bool]]:
    output = subprocess.run(
        ['/sbin/mount'], capture_output=True, text=True, timeout=10, check=True,
    ).stdout
    for line in output.splitlines():
        match = _DARWIN_MOUNT.search(line)
        if match:
            options = [option.strip() for option in match.group('options').split(',')]
            yield match.group('point'), 'local' in options


def _mounts() -> Iterator[Tuple[str, bool]]:
    if sys.platform == 'darwin':
        return _darwin_mounts()
    return _linux_mounts()


def file_system_is_local(path: str) -> bool:
    """Whether path is on a local file system; False when that cannot be told."""
    resolved = Path(os.path.realpath(path))
    best: Optional[Tuple[int, bool]] = None
    try:
        for point, local in _mounts():
            mount = Path(point)
            if resolved == mount or mount in resolved.parents:
                depth = len(mount.parts)
                if best is None or depth >= best[0]:
                    best = (depth, local)
    except (OSError, subprocess.SubprocessError):
        return False
    return best is not None and best[1]


def journal_mode(database: str) -> str:
    """MAGE_SQLITE_JOURNAL_MODE when set, else WAL on a local file system, else delete."""
    configured = (os.getenv(JOURNAL_MODE_ENV_VAR) or '').strip().lower()
    if configured in JOURNAL_MODES:
        return configured
    folder = os.path.dirname(os.path.abspath(database))
    return 'wal' if file_system_is_local(folder) else 'delete'


def make_private(database: str) -> None:
    """
    The database holds session tokens and password hashes: readable by its owner only, as
    the secrets key is. SQLite gives its -wal and -shm files the database file's mode.
    """
    try:
        os.close(os.open(database, os.O_CREAT | os.O_RDWR, 0o600))
    except OSError:
        return
    for path in (database, *(database + suffix for suffix in ('-wal', '-shm', '-journal'))):
        try:
            status = os.stat(path)
            if status.st_uid == os.getuid() and status.st_mode & 0o077:
                os.chmod(path, status.st_mode & 0o700)
        except OSError:
            continue


def set_journal_mode(connection, mode: str) -> Optional[str]:
    """
    Sets mode on a new connection and returns the mode in force. Switching an existing
    database to WAL needs a moment with no other connection; until then the file keeps its
    mode and a later connection tries again.
    """
    try:
        row = connection.execute(f'PRAGMA journal_mode={mode}').fetchone()
    except Exception:
        return None
    return row[0] if row else None
