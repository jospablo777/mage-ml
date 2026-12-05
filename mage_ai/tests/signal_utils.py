"""
SIGTERM from a patched wait, for tests of code that cleans up when it is stopped.

Patching `time.sleep` patches it for every thread of the process. A test whose patched
sleep sent the process SIGTERM ended its xdist worker when another thread (one an earlier
test left running) slept while the handler under test was not set, and the run then hung
at 99 % until the step's limit (I-818).
"""
import os
import signal
import threading
import time
from typing import Callable

_sleep = time.sleep


def sigterm_on_sleep() -> Callable[[float], None]:
    """A stand-in for time.sleep that sends this process SIGTERM when the calling test's
    thread calls it, and sleeps when any other thread does."""
    test_thread = threading.current_thread()

    def sleep(seconds: float) -> None:
        if threading.current_thread() is test_thread:
            os.kill(os.getpid(), signal.SIGTERM)
        else:
            _sleep(seconds)

    return sleep
