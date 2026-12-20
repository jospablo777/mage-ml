"""
A server whose shutdown does not end exits after a bounded wait, with every thread's stack.

After SIGTERM a server logged "Stop scheduler." and then kept one thread at 100% CPU for 16
minutes, answering nothing, until it was killed. Python waits for every non-daemon thread at
exit, so one thread that ignores the stop keeps the process alive. Once the shutdown starts,
a daemon thread waits MAGE_SHUTDOWN_TIMEOUT_SECONDS (30 by default; 0 turns it off). Then it
names the threads still alive, prints their stacks to stderr, kills the processes the server
started (the scheduler, kernels, multiprocessing children and their children) and exits
with 1. A second SIGTERM or SIGINT during the wait does the same at once: the watchdog
thread hears it through the signal wakeup pipe, because the main thread, waiting for the
other threads, no longer runs Python signal handlers.

faulthandler's own timer fires 5 s after the wait, for a thread that never releases the
GIL. It prints the stacks and exits, but it cannot kill the children: they may outlive the
server in that case.

Where the watchdog starts: the event loop's SIGTERM callback, the SIGTERM handler used
outside the loop, and the finally of start_server (Ctrl-C reaches it). An event loop that is
stuck before its SIGTERM callback runs never starts the watchdog.
"""
import faulthandler
import math
import os
import select
import signal
import sys
import threading
import time
from typing import List, Optional

TIMEOUT_ENV = 'MAGE_SHUTDOWN_TIMEOUT_SECONDS'
DEFAULT_TIMEOUT_SECONDS = 30.0
BACKSTOP_SECONDS = 5.0
CHILDREN_WAIT_SECONDS = 2.0
GRACE_AFTER_TIMEOUT_SECONDS = 10.0
STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)

_lock = threading.Lock()
_exiting = threading.Lock()
_watchdog: Optional[threading.Thread] = None
_wakeup: Optional[tuple] = None  # (read end, write end) of the signal wakeup pipe


def timeout_seconds(value: Optional[str] = None) -> float:
    """
    The wait from the start of the shutdown, from value or else MAGE_SHUTDOWN_TIMEOUT_SECONDS;
    0 or less turns the watchdog off.
    """
    if value is None:
        value = os.getenv(TIMEOUT_ENV, '')
    value = str(value).strip()
    if not value:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        seconds = float(value)
    except ValueError:
        return DEFAULT_TIMEOUT_SECONDS
    return seconds if math.isfinite(seconds) else DEFAULT_TIMEOUT_SECONDS


def grace_period_seconds(value: Optional[str] = None) -> int:
    """
    The time a process manager should give a stopping server before it kills it: the
    watchdog's timeout plus 10 s, so the stacks reach the logs. 10 with the watchdog off.
    """
    seconds = timeout_seconds(value)
    if seconds <= 0:
        return int(GRACE_AFTER_TIMEOUT_SECONDS)
    return int(math.ceil(seconds + GRACE_AFTER_TIMEOUT_SECONDS))


def arm(reason: str) -> Optional[threading.Thread]:
    """Start the watchdog once; later calls return the running one."""
    global _watchdog
    seconds = timeout_seconds()
    if seconds <= 0:
        return None
    # On each call: a closing event loop puts its own signal settings back.
    _listen_for_a_second_signal()
    with _lock:
        if _watchdog is not None:
            return _watchdog
        _watchdog = threading.Thread(
            target=_wait,
            args=(seconds, reason),
            name='mage-shutdown-watchdog',
            daemon=True,
        )
    try:
        faulthandler.dump_traceback_later(
            seconds + BACKSTOP_SECONDS, repeat=False, file=_stream(), exit=True,
        )
    except (AttributeError, OSError, RuntimeError, ValueError):
        # No file descriptor behind stderr: the Python watchdog alone.
        pass
    _watchdog.start()
    return _watchdog


def _listen_for_a_second_signal() -> None:
    global _wakeup
    if os.name != 'posix' or threading.current_thread() is not threading.main_thread():
        return
    try:
        if _wakeup is None:
            read_end, write_end = os.pipe()
            os.set_blocking(read_end, False)
            os.set_blocking(write_end, False)
            _wakeup = (read_end, write_end)
        for signum in STOP_SIGNALS:
            signal.signal(signum, _on_second_signal)
        signal.set_wakeup_fd(_wakeup[1], warn_on_full_buffer=False)
    except (OSError, RuntimeError, ValueError):
        pass


def _on_second_signal(signum, _frame) -> None:
    # Runs only when the main thread runs Python; the watchdog thread hears it otherwise.
    _exit_now(_again(signum))


def _again(signum: int) -> str:
    return f'The server got {signal.Signals(signum).name} again while it stopped.'


def _stream():
    return sys.__stderr__ if sys.__stderr__ is not None else sys.stderr


def _wait(seconds: float, reason: str) -> None:
    deadline = time.monotonic() + seconds
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            _exit_now(f'The server did not stop in {seconds:g} s after {reason}.')
            return
        if _wakeup is None:
            time.sleep(left)
            continue
        try:
            ready, _, _ = select.select([_wakeup[0]], [], [], left)
            received = os.read(_wakeup[0], 512) if ready else b''
        except (BlockingIOError, InterruptedError):
            continue
        except OSError:
            time.sleep(left)
            continue
        for signum in received:
            if signum in STOP_SIGNALS:
                _exit_now(_again(signum))
                return


def _exit_now(message: str) -> None:
    """Print the live threads and their stacks, kill the server's children, exit with 1."""
    # A second signal while the watchdog already exits: let that one finish.
    if not _exiting.acquire(blocking=False):
        return
    # A thread spinning on the GIL would make each of the steps below wait for it.
    sys.setswitchinterval(1e-5)
    stream = _stream()
    try:
        current = threading.current_thread()
        alive = [
            f'{thread.name} (daemon)' if thread.daemon else thread.name
            for thread in threading.enumerate()
            if thread is not current
        ]
        stream.write(f'{message} Threads alive: {", ".join(alive)}. Their stacks:\n')
        stream.flush()
        faulthandler.dump_traceback(file=stream, all_threads=True)
        stream.flush()
    except Exception:
        pass
    try:
        _kill_children(stream)
    finally:
        os._exit(1)


def _kill_children(stream) -> None:
    """SIGKILL to every process the server started, then at most 2 s for them to go."""
    try:
        children = _descendants(os.getpid())
    except Exception:
        children = []
    for pid in children:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    deadline = time.monotonic() + CHILDREN_WAIT_SECONDS
    alive = children
    while alive and time.monotonic() < deadline:
        alive = [pid for pid in alive if _running(pid)]
        if alive:
            time.sleep(0.05)
    if alive:
        try:
            stream.write(f'Processes still alive after SIGKILL: {alive}\n')
            stream.flush()
        except Exception:
            pass


def _descendants(pid: int) -> List[int]:
    """The process tree under pid: from /proc on Linux, from psutil elsewhere."""
    if os.path.isdir(f'/proc/{pid}/task'):
        found = []
        pending = [pid]
        while pending:
            parent = pending.pop()
            try:
                tasks = os.listdir(f'/proc/{parent}/task')
            except OSError:
                continue
            for task in tasks:
                try:
                    with open(f'/proc/{parent}/task/{task}/children', encoding='ascii') as file:
                        children = [int(child) for child in file.read().split()]
                except (OSError, ValueError):
                    continue
                found.extend(children)
                pending.extend(children)
        return found
    import psutil

    return [child.pid for child in psutil.Process(pid).children(recursive=True)]


def _running(pid: int) -> bool:
    """Alive and not a zombie; a zombie child of this process is reaped."""
    try:
        if os.waitpid(pid, os.WNOHANG)[0] == pid:
            return False
    except ChildProcessError:
        pass
    except OSError:
        return False
    if os.path.isdir('/proc/self'):
        try:
            with open(f'/proc/{pid}/stat', encoding='utf-8', errors='replace') as file:
                return file.read().rsplit(')', 1)[1].split()[0] != 'Z'
        except FileNotFoundError:
            return False
        except (OSError, IndexError):
            pass
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False
