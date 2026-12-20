"""
A worker that cannot reach the metadata database waits for it before it records what a block
run did.

L-278: the database stopped while a block ran. The block's function finished, then the check
before its output write raised OperationalError: the block counted as failed, the failure
could not be recorded either, the block run stayed RUNNING, and once the database was back
the crash check ran the block again in full, repeating its side effects. The check and the
writes of the block run's result now try again, with a growing wait, while the database is
unreachable (a stopped server, a dropped connection, a lock), for up to
DATABASE_PATIENCE_SECONDS. While the worker waits its job is alive, so the crash check does
not run the block again.
"""
import logging
import time
from functools import wraps
from typing import Callable, TypeVar

import sqlalchemy

logger = logging.getLogger(__name__)

# Long enough for a database restart or a failover; giving up runs the block again.
DATABASE_PATIENCE_SECONDS = 600

FIRST_WAIT_SECONDS = 0.5
LONGEST_WAIT_SECONDS = 10.0

T = TypeVar('T')


def unreachable(error: BaseException) -> bool:
    """The database could not be reached or could not take the statement for now."""
    if isinstance(error, (
        sqlalchemy.exc.OperationalError,
        sqlalchemy.exc.InterfaceError,
        sqlalchemy.exc.DisconnectionError,
        sqlalchemy.exc.PendingRollbackError,
    )):
        return True
    return isinstance(error, sqlalchemy.exc.DBAPIError) and bool(
        getattr(error, 'connection_invalidated', False),
    )


def patiently(func: Callable[[], T], what: str) -> T:
    """func(), tried again while the database is unreachable, for DATABASE_PATIENCE_SECONDS."""
    from mage_ai.orchestration.db import db_connection

    started = time.monotonic()
    wait = FIRST_WAIT_SECONDS
    tries = 0
    while True:
        tries += 1
        try:
            return func()
        except Exception as error:
            if not unreachable(error):
                raise
            try:
                db_connection.session.rollback()
            except Exception:
                pass
            waited = time.monotonic() - started
            if waited >= DATABASE_PATIENCE_SECONDS:
                logger.error(
                    '%s could not reach the metadata database in %d s (%d tries): %s. If the '
                    'block runs again, it may repeat its side effects.',
                    what, waited, tries, _first_line(error),
                )
                raise
            if tries == 1 or tries % 10 == 0:
                logger.warning(
                    '%s: the metadata database is unreachable (%s). Trying again for up to '
                    '%d s.', what, _first_line(error), DATABASE_PATIENCE_SECONDS,
                )
            time.sleep(wait)
            wait = min(wait * 2, LONGEST_WAIT_SECONDS)


def patient(what: str):
    """Decorator: a scheduler callback for a block (block_uuid first) run with patiently."""

    def decorator(func):
        @wraps(func)
        def wrapper(self, block_uuid, *args, **kwargs):
            return patiently(
                lambda: func(self, block_uuid, *args, **kwargs),
                f'{what} of block {block_uuid}',
            )

        return wrapper

    return decorator


def _first_line(error: BaseException) -> str:
    text = str(getattr(error, 'orig', None) or error).strip()
    return text.splitlines()[0] if text else type(error).__name__
