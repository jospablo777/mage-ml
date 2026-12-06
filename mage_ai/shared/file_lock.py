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
