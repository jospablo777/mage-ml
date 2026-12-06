"""
One change at a time to a project's pipelines (their metadata.yaml): adding or deleting a
block, or an update from the API.

Each request loaded the pipeline, changed it in memory and wrote it whole: changes made at
once overwrote each other. With 8 clients adding 40 blocks to one pipeline, 33 were lost from
metadata.yaml, their files left behind, every answer a success; updates of the description
at the same time also brought deleted blocks back (I-933). A change now holds the project's
pipelines lock and starts from the pipeline as saved.

The lock is a file lock (.mage/pipelines.lock): it holds across the server's threads, its
event loop and other processes (the scheduler, `mage run`, a second server on the project).
A change made inside another (a delete that updates the blocks after it, a block API call
that adds through the model) sees the lock is held and does not take it again; a ContextVar
tells, so that two coroutines on the same thread are two changes, not one nested in the other.
A task created inside a change copies its context and counts as part of it: it must end
before the change does (gather, await), never outlive it.
"""
import asyncio
import contextvars
import fcntl
import os
import time
from contextlib import asynccontextmanager, contextmanager

# How long a change waits for another before failing (seconds).
WAIT_SECONDS = 30
# On the server's event loop thread a synchronous change cannot wait: the change it waits for
# may be a coroutine of the same loop. It tries for this long, then fails readably.
EVENT_LOOP_WAIT_SECONDS = 2
POLL_SECONDS = 0.005

_held = contextvars.ContextVar('mage_pipeline_changes_held', default=frozenset())


class PipelineBusyError(Exception):
    pass


def lock_path(repo_path: str) -> str:
    return os.path.join(repo_path, '.mage', 'pipelines.lock')


def _key(repo_path: str) -> str:
    return os.path.realpath(repo_path)


def holding(repo_path: str) -> bool:
    """Whether this thread or task is inside a change to the project's pipelines."""
    return _key(repo_path) in _held.get()


def _on_event_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def _try_lock(file) -> bool:
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def _busy() -> PipelineBusyError:
    return PipelineBusyError(
        'Another change to this project\'s pipelines is still being saved. Nothing was '
        'changed; try again in a moment.'
    )


def _open(repo_path: str):
    path = lock_path(repo_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    return open(path, 'a', encoding='utf-8')


@contextmanager
def changing(repo_path: str):
    """Holds the project's pipelines lock for the with block. Yields True when this call took
    it (the caller starts from the pipeline as saved), False inside a change already held."""
    key = _key(repo_path)
    if key in _held.get():
        yield False
        return
    with _open(repo_path) as file:
        if _on_event_loop():
            deadline = time.monotonic() + EVENT_LOOP_WAIT_SECONDS
            while not _try_lock(file):
                if time.monotonic() > deadline:
                    raise _busy()
                time.sleep(POLL_SECONDS)
        else:
            fcntl.flock(file, fcntl.LOCK_EX)
        token = _held.set(_held.get() | {key})
        try:
            yield True
        finally:
            _held.reset(token)
            fcntl.flock(file, fcntl.LOCK_UN)


@asynccontextmanager
async def changing_async(repo_path: str):
    """changing() for coroutines: waits without holding the event loop, and a cancelled wait
    leaves no lock behind."""
    key = _key(repo_path)
    if key in _held.get():
        yield False
        return
    with _open(repo_path) as file:
        deadline = time.monotonic() + WAIT_SECONDS
        while not _try_lock(file):
            if time.monotonic() > deadline:
                raise _busy()
            await asyncio.sleep(POLL_SECONDS)
        token = _held.set(_held.get() | {key})
        try:
            yield True
        finally:
            _held.reset(token)
            fcntl.flock(file, fcntl.LOCK_UN)
