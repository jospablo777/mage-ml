"""
Gives memory a long-running process freed back to the system, so the server's resident
memory follows what it holds now (L-212).

A large API answer, such as 10,000 pipeline runs with their block runs (about 160 MB while
it is built), left the server's resident memory near that mark after it was sent: its
SQLAlchemy objects form reference cycles, which wait for Python's rare full collection, and
glibc keeps freed memory in its heaps, returning only the top of a heap. A client reading a
list that grows by a run a minute raised the server's memory every minute (25 MB a day in
the 72-hour soak). release() runs a full collection (about 40 ms on a server) and glibc's
malloc_trim(0), which hands the free pages back (about 1 ms for 80 MB).

The server checks every MAGE_MEMORY_RELEASE_SECONDS (60) on its event loop, and the
scheduler after a pass at most that often; a check releases only when the resident memory
grew by GROWTH_BYTES since the last release, so an idle server never pauses for it. 0 or
off turns it off. Where malloc_trim does not exist (musl, macOS, Windows) only the
collection runs.
"""
import ctypes
import ctypes.util
import functools
import gc
import os
import sys
import time
from typing import Callable, Mapping, Optional

DEFAULT_INTERVAL_SECONDS = 60
ENV_NAME = 'MAGE_MEMORY_RELEASE_SECONDS'
# Growth of the resident memory since the last release that makes a check release.
GROWTH_BYTES = 16 * 2**20


@functools.lru_cache(maxsize=1)
def _trim_function() -> Optional[Callable[[int], int]]:
    if not sys.platform.startswith('linux'):
        return None
    try:
        libc = ctypes.CDLL(ctypes.util.find_library('c') or 'libc.so.6')
        trim = libc.malloc_trim
    except (OSError, AttributeError):
        return None
    trim.argtypes = [ctypes.c_size_t]
    trim.restype = ctypes.c_int
    return trim


def release() -> bool:
    """True when memory went back to the system."""
    gc.collect()
    trim = _trim_function()
    if trim is None:
        return False
    return bool(trim(0))


def interval_seconds(environ: Mapping[str, str] = os.environ) -> float:
    """Seconds between releases; 0 is off."""
    text = (environ.get(ENV_NAME) or '').strip()
    if not text:
        return DEFAULT_INTERVAL_SECONDS
    if text.lower() == 'off':
        return 0
    try:
        seconds = float(text)
    except ValueError:
        seconds = -1
    if seconds < 0:
        print(f'[WARNING] {ENV_NAME} is {text!r}, not a number of seconds or off: the '
              f'default, {DEFAULT_INTERVAL_SECONDS}, is used.')
        return DEFAULT_INTERVAL_SECONDS
    return seconds


def resident_bytes() -> Optional[int]:
    """This process's resident memory, where /proc tells it."""
    try:
        with open('/proc/self/statm', encoding='ascii') as file:
            return int(file.read().split()[1]) * os.sysconf('SC_PAGE_SIZE')
    except (OSError, ValueError, IndexError):
        return None


class Releaser:
    """
    check() releases when the resident memory grew by `growth` bytes over the lowest it was
    since the last release (always where it cannot be read), and once more at the check
    after; maybe() also waits the interval.
    """

    def __init__(
        self,
        interval: Optional[float] = None,
        clock: Callable[[], float] = time.monotonic,
        resident: Callable[[], Optional[int]] = resident_bytes,
        growth: int = GROWTH_BYTES,
    ):
        self.interval = interval_seconds() if interval is None else interval
        self.clock = clock
        self.resident = resident
        self.growth = growth
        self.last = clock()
        self.floor = resident()
        self.follow_up = False

    def maybe(self) -> None:
        if not self.interval:
            return
        now = self.clock()
        if now - self.last < self.interval:
            return
        self.last = now
        self.check()

    def check(self) -> None:
        try:
            current = self.resident()
            if not self.follow_up and current is not None and self.floor is not None:
                if current - self.floor < self.growth:
                    self.floor = min(self.floor, current)
                    return
            release()
            # The last API answer's objects live until the server's next request: the next
            # check releases again, for what was freed after this one.
            self.follow_up = not self.follow_up
            self.floor = self.resident()
        except Exception as error:  # noqa: BLE001 - never stops the loop it serves
            print(f'[WARNING] Giving freed memory back to the system failed: {error}')


def start_in_server(environ: Mapping[str, str] = os.environ):
    """The server's periodic release on its event loop; None when off."""
    seconds = interval_seconds(environ)
    if not seconds:
        return None
    from tornado.ioloop import PeriodicCallback

    callback = PeriodicCallback(Releaser(seconds).check, seconds * 1000)
    callback.start()
    return callback
