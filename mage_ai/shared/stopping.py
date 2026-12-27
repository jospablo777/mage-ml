"""
Ctrl+C in a `mage run`. The first one lets the blocks that run finish and starts no other
block and no retry; the second ends the programs the run started, its temporary folders and
the process. Without this, the first Ctrl+C cancelled a coroutine that waited for a thread:
the run went on with every block left, and after the second the interpreter was shutting
down, so blocks failed and were tried again with their waits (F-17).
"""
import os
import shutil
import signal
import threading
import time
from contextlib import contextmanager
from typing import Callable, Dict, Iterator, List

# The exit code of a command stopped with Ctrl+C: 128 + SIGINT.
EXIT_CODE = 130
# How long the second Ctrl+C waits for the run to be recorded as cancelled.
RECORD_SECONDS = 3.0

_requested = threading.Event()
_installed = False
_running: Dict[int, str] = {}
_folders: set = set()
_on_exit: List[Callable[[], None]] = []


class RunStopped(Exception):
    """The run was stopped with Ctrl+C before its last block."""

    retryable = False


def requested() -> bool:
    return _requested.is_set()


def check() -> None:
    """Raises RunStopped after a Ctrl+C."""
    if _requested.is_set():
        raise RunStopped('The run was stopped with Ctrl+C.')


def pause(seconds: float) -> bool:
    """Waits, as time.sleep. A Ctrl+C in a `mage run` ends the wait: then it returns False."""
    if _installed:
        return not _requested.wait(seconds)
    time.sleep(seconds)
    return True


def running_count() -> int:
    """How many blocks run now."""
    return len(_running)


@contextmanager
def running(name: str) -> Iterator[None]:
    """Names what this thread runs, for the message of the first Ctrl+C."""
    key = threading.get_ident()
    _running[key] = name
    try:
        yield
    finally:
        _running.pop(key, None)


def track_folder(path: str) -> str:
    """Has the second Ctrl+C, which ends the process without running any finally, remove the
    temporary folder. drop_folder removes it before."""
    _folders.add(path)
    return path


def drop_folder(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)
    _folders.discard(path)


@contextmanager
def temporary_folder(path: str) -> Iterator[str]:
    """The folder until the end of the with block."""
    track_folder(path)
    try:
        yield path
    finally:
        drop_folder(path)


@contextmanager
def before_exit(callback: Callable[[], None]) -> Iterator[None]:
    """Runs the callback when the second Ctrl+C ends the process."""
    _on_exit.append(callback)
    try:
        yield
    finally:
        _on_exit.remove(callback)


def _say(text: str) -> None:
    # Not print: a signal handler can run inside a print of the same thread.
    try:
        os.write(2, f'\n{text}\n'.encode())
    except OSError:
        pass


def _exit_now() -> None:
    from mage_ai.shared.processes import _run_cleanup, terminate_descendants

    _say('Stopping now.')
    terminate_descendants(timeout=1.0)
    for path in list(_folders):
        shutil.rmtree(path, ignore_errors=True)
    for callback in list(_on_exit):
        _run_cleanup(callback, timeout=RECORD_SECONDS)
    os._exit(EXIT_CODE)


@contextmanager
def on_interrupt() -> Iterator[None]:
    """Handles Ctrl+C for the with block. Only the main thread can: elsewhere (a server's
    thread) it changes nothing."""
    global _installed

    if threading.current_thread() is not threading.main_thread() or _installed:
        yield
        return
    presses = 0

    def handle(_signum, _frame):
        nonlocal presses
        presses += 1
        if presses > 2:
            os._exit(EXIT_CODE)
        if presses == 2:
            _exit_now()
        _requested.set()
        names = ', '.join(dict.fromkeys(_running.values()))
        after = f'Stopping after {names}, which is running.' if len(_running) == 1 else (
            f'Stopping after the blocks that run now: {names}.' if names else 'Stopping.')
        _say(f'{after} Press Ctrl+C again to stop now.')

    previous = signal.signal(signal.SIGINT, handle)
    _requested.clear()
    _installed = True
    try:
        yield
    finally:
        _installed = False
        _requested.clear()
        signal.signal(signal.SIGINT, previous or signal.default_int_handler)
