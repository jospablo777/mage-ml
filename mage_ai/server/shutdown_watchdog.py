"""
A server whose shutdown does not end exits after a bounded wait, with every thread's stack.

After SIGTERM a server logged "Stop scheduler." and then kept one thread at 100% CPU for 16
minutes, answering nothing, until it was killed. Python waits for every non-daemon thread at
exit, so one thread that ignores the stop keeps the process alive. Once the shutdown starts,
a daemon thread waits MAGE_SHUTDOWN_TIMEOUT_SECONDS (30 by default; 0 turns it off), then
names the threads still alive, prints their stacks to stderr and exits with 1. faulthandler's
own timer does the same 5 s later, for a thread that never releases the GIL.
"""
import faulthandler
import math
import os
import sys
import threading
import time
from typing import Optional

TIMEOUT_ENV = 'MAGE_SHUTDOWN_TIMEOUT_SECONDS'
DEFAULT_TIMEOUT_SECONDS = 30.0
BACKSTOP_SECONDS = 5.0

_lock = threading.Lock()
_watchdog: Optional[threading.Thread] = None


def timeout_seconds() -> float:
    """The wait from the start of the shutdown; 0 or less turns the watchdog off."""
    value = os.getenv(TIMEOUT_ENV, '').strip()
    if not value:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        seconds = float(value)
    except ValueError:
        return DEFAULT_TIMEOUT_SECONDS
    return seconds if math.isfinite(seconds) else DEFAULT_TIMEOUT_SECONDS


def arm(reason: str) -> Optional[threading.Thread]:
    """Start the watchdog once; later calls return the running one."""
    global _watchdog
    seconds = timeout_seconds()
    if seconds <= 0:
        return None
    with _lock:
        if _watchdog is not None:
            return _watchdog
        _watchdog = threading.Thread(
            target=_expire,
            args=(seconds, reason),
            name='mage-shutdown-watchdog',
            daemon=True,
        )
    stream = _stream()
    try:
        faulthandler.dump_traceback_later(
            seconds + BACKSTOP_SECONDS, repeat=False, file=stream, exit=True,
        )
    except (AttributeError, OSError, RuntimeError, ValueError):
        # No file descriptor behind stderr: the Python watchdog alone.
        pass
    _watchdog.start()
    return _watchdog


def _stream():
    return sys.__stderr__ if sys.__stderr__ is not None else sys.stderr


def _expire(seconds: float, reason: str) -> None:
    time.sleep(seconds)
    stream = _stream()
    try:
        current = threading.current_thread()
        alive = [
            f'{thread.name} (daemon)' if thread.daemon else thread.name
            for thread in threading.enumerate()
            if thread is not current
        ]
        stream.write(
            f'The server did not stop in {seconds:g} s after {reason}. '
            f'Threads alive: {", ".join(alive)}. Their stacks:\n',
        )
        stream.flush()
        faulthandler.dump_traceback(file=stream, all_threads=True)
        stream.flush()
    except Exception:
        pass
    finally:
        os._exit(1)
