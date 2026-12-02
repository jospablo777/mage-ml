"""
A process's background poster: one thread posts items from a bounded queue, in batches, so
the code that emits them never waits on the network. A full queue drops items and counts
them; a backend that is down is reported once a minute, not per item. Lineage events
(orchestration/lineage.py) and trace spans (orchestration/traces.py) go through one.
"""
import atexit
import os
import queue
import threading
import time
from typing import Callable, Dict, List, Optional


class BackgroundPoster:
    """Subclasses say how a batch is posted and what a failed one reports."""

    #: Most items in one post, and how long a batch waits to fill (seconds).
    batch_size = 1
    batch_wait = 0.0
    queue_size = 4096
    thread_name = 'mage-poster'

    def __init__(self, settings: Dict):
        self.settings = settings
        self.pid = os.getpid()
        self.queue: 'queue.Queue' = queue.Queue(maxsize=self.queue_size)
        self.sent = self.failed = self.dropped = 0
        self._warned_at = 0.0
        threading.Thread(target=self._loop, name=self.thread_name, daemon=True).start()

    def emit(self, item: Dict) -> None:
        try:
            self.queue.put_nowait(item)
        except queue.Full:
            self.dropped += 1

    def flush(self, seconds: float) -> None:
        """Waits up to `seconds` for what is queued to be posted."""
        deadline = time.monotonic() + seconds
        while self.queue.unfinished_tasks and time.monotonic() < deadline:
            time.sleep(0.02)

    def post(self, batch: List[Dict]) -> None:
        raise NotImplementedError

    def failure(self, batch: List[Dict], error: Exception) -> str:
        raise NotImplementedError

    def _loop(self) -> None:
        while True:
            batch = [self.queue.get()]
            deadline = time.monotonic() + self.batch_wait
            while len(batch) < self.batch_size:
                try:
                    batch.append(self.queue.get(timeout=max(0.0, deadline - time.monotonic())))
                except queue.Empty:
                    break
            try:
                self.post(batch)
                self.sent += len(batch)
            except Exception as error:
                self.failed += len(batch)
                # One line a minute: a backend that is down does not flood the log.
                if time.monotonic() - self._warned_at > 60:
                    self._warned_at = time.monotonic()
                    print(self.failure(batch, error))
            finally:
                for _ in batch:
                    self.queue.task_done()


class PerProcess:
    """
    The process's poster for the settings in effect: made at the first use, and made again
    after a fork (a child cannot use its parent's thread) or when the settings change.
    Flushed when the process ends; block runs end in multiprocessing children, which skip
    atexit, so a multiprocessing finalizer flushes there.
    """

    def __init__(self, make: Callable[[Dict], BackgroundPoster], flush_seconds: float):
        self._make = make
        self._flush_seconds = flush_seconds
        self._lock = threading.Lock()
        self.current: Optional[BackgroundPoster] = None

    def get(self, settings: Optional[Dict]) -> Optional[BackgroundPoster]:
        if settings is None:
            return None
        with self._lock:
            poster = self.current
            if poster is None or poster.settings != settings or poster.pid != os.getpid():
                poster = self.current = self._make(settings)
                atexit.register(poster.flush, self._flush_seconds)
                from multiprocessing import util

                util.Finalize(None, poster.flush, args=(self._flush_seconds,), exitpriority=10)
        return poster

    def flush(self, seconds: float) -> None:
        if self.current is not None:
            self.current.flush(seconds)
