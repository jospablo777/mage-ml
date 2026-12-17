"""
One process at a time on a project file that is read, changed and written back (datasets.yaml,
the Delta Sharing tokens): without it, two changes at once each read the file and the second
write lost the first's change.
"""
import fcntl
import os
from contextlib import contextmanager


@contextmanager
def locked(path: str):
    """An exclusive lock on path (created if missing), held for the with block, across
    threads and processes of the machine."""
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    with open(path, 'a', encoding='utf-8') as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(file, fcntl.LOCK_UN)


@contextmanager
def shared(path: str):
    """A shared lock on path (created if missing), held for the with block: any number of
    holders, and held() sees them from another process or open file."""
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    with open(path, 'a', encoding='utf-8') as file:
        fcntl.flock(file, fcntl.LOCK_SH)
        try:
            yield
        finally:
            fcntl.flock(file, fcntl.LOCK_UN)


@contextmanager
def exclusive_unless_held(path: str):
    """Yields True with path's exclusive lock held for the with block, or False at once
    when another holds a lock on it. A missing file is created."""
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    with open(path, 'a', encoding='utf-8') as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(file, fcntl.LOCK_UN)
