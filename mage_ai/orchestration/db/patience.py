"""
A worker that cannot reach the metadata database waits for it before it records what a block
run did.

L-278: the database stopped while a block ran. The block's function finished, then the check
before its output write raised OperationalError: the block counted as failed, the failure
could not be recorded either, the block run stayed RUNNING, and once the database was back
the crash check ran the block again in full, repeating its side effects. The check and the
writes of the block run's result now try again, with a growing wait, while the database is
unreachable (a stopped server, a dropped connection, a lock), for up to
MAGE_DATABASE_OUTAGE_SECONDS (600 by default). While the worker waits its job is alive, so
the crash check does not run the block again.

A worker that waited that long gives up and leaves a note in the variables folder. The crash
check reads it once the database is back and fails the block run with a message naming the
outage, in place of running the block again: its side effects may be done.
"""
import json
import logging
import math
import os
import time
from datetime import datetime
from functools import wraps
from typing import Callable, Dict, Optional, Tuple, TypeVar

import sqlalchemy

logger = logging.getLogger(__name__)

OUTAGE_ENV = 'MAGE_DATABASE_OUTAGE_SECONDS'
# Long enough for a database restart or a failover.
DEFAULT_OUTAGE_SECONDS = 600.0
FIRST_WAIT_SECONDS = 0.5
LONGEST_WAIT_SECONDS = 10.0
OUTAGES_FOLDER = '.block_run_outages'

T = TypeVar('T')

_given_up = set()
_notes_folder: Optional[str] = None


def outage_seconds() -> float:
    """How long a worker waits for the database; 0 does not wait."""
    value = os.getenv(OUTAGE_ENV, '').strip()
    if not value:
        return DEFAULT_OUTAGE_SECONDS
    try:
        seconds = float(value)
    except ValueError:
        return DEFAULT_OUTAGE_SECONDS
    return max(seconds, 0.0) if math.isfinite(seconds) else DEFAULT_OUTAGE_SECONDS


# SQLite raises OperationalError for permanent errors too ("no such table", a syntax error):
# only these pass.
SQLITE_PASSING = (
    'database is locked',
    'database table is locked',
    'unable to open database file',
    'disk i/o error',
)
# MySQL and MariaDB drivers file errors under classes that do not say whether waiting helps:
# mysql-connector-python (mage-ml[mysql]) raises DatabaseError for a refused connection
# (2003) and a deadlock (1213), PyMySQL raises OperationalError for every server error it
# does not map, such as an unknown column (1054). Their error number decides, whatever the
# class: client errors (2000 to 2999: the connection) pass, and these server errors: too
# many connections, shutdown, network errors, a lock wait timeout, a deadlock, a killed
# connection, read-only during a failover.
MYSQL_PASSING = frozenset([
    1040, 1053, 1152, 1158, 1159, 1160, 1161, 1205, 1213, 1290, 1836, 1927, 4031,
])


def unreachable(error: BaseException) -> bool:
    """The database could not be reached or could not take the statement for now."""
    if isinstance(error, (
        sqlalchemy.exc.InterfaceError,
        sqlalchemy.exc.DisconnectionError,
        sqlalchemy.exc.PendingRollbackError,
    )):
        return True
    if not isinstance(error, sqlalchemy.exc.DBAPIError):
        return False
    if getattr(error, 'connection_invalidated', False):
        return True
    original = getattr(error, 'orig', None)
    module = type(original).__module__ if original is not None else ''
    if module.startswith(('pymysql', 'MySQLdb', 'mysql')):
        code = getattr(original, 'errno', None)
        if not isinstance(code, int) and getattr(original, 'args', None):
            code = original.args[0]
        if isinstance(code, int):
            return 2000 <= code < 3000 or code in MYSQL_PASSING
        return isinstance(error, sqlalchemy.exc.OperationalError)
    if not isinstance(error, sqlalchemy.exc.OperationalError):
        return False
    if module.startswith('sqlite3'):
        text = str(original).lower()
        return any(passing in text for passing in SQLITE_PASSING)
    # PostgreSQL's operational errors are connections, resources and an administrator's
    # actions: all pass.
    return True


def patiently(
    func: Callable[[], T],
    what: str,
    block_run_id: Optional[int] = None,
    attempt: Optional[int] = None,
) -> T:
    """
    func(), tried again while the database is unreachable, for up to outage_seconds(). With
    a block run, giving up leaves the note the crash check reads for that attempt, and a
    later call for that attempt in this process does not wait again.
    """
    from mage_ai.orchestration.db import db_connection

    patience = outage_seconds()
    if block_run_id is not None and (block_run_id, attempt) in _given_up:
        patience = 0.0
    started = time.monotonic()
    wait = FIRST_WAIT_SECONDS
    tries = 0
    while True:
        tries += 1
        try:
            result = func()
        except Exception as error:
            if not unreachable(error):
                raise
            try:
                db_connection.session.rollback()
            except Exception:
                pass
            waited = time.monotonic() - started
            if waited >= patience:
                if patience > 0:
                    logger.error(
                        '%s could not reach the metadata database in %d s (%d tries): %s. '
                        'The block run fails once the database is back; it does not run '
                        'again, because its side effects may be done.',
                        what, waited, tries, _first_line(error),
                    )
                if block_run_id is not None:
                    give_up(block_run_id, attempt, what, waited, error)
                raise
            if tries == 1:
                deadline = datetime.now().timestamp() + patience
                logger.warning(
                    '%s: the metadata database is unreachable (%s). Waiting for it until '
                    '%s (%s %d s).', what, _first_line(error),
                    datetime.fromtimestamp(deadline).isoformat(timespec='seconds'),
                    OUTAGE_ENV, patience,
                )
            time.sleep(min(wait, max(patience - waited, 0.0)))
            wait = min(wait * 2, LONGEST_WAIT_SECONDS)
        else:
            if tries > 1:
                logger.warning(
                    '%s: the metadata database answers again after %d s (%d tries).',
                    what, time.monotonic() - started, tries,
                )
            return result


def patient(what: str):
    """Decorator: a scheduler callback for a block (block_uuid first) run with patiently."""

    def decorator(func):
        @wraps(func)
        def wrapper(self, block_uuid, *args, **kwargs):
            block_run_id, attempt = _block_run(self, block_uuid)
            return patiently(
                lambda: func(self, block_uuid, *args, **kwargs),
                f'{what} of block {block_uuid}',
                block_run_id=block_run_id,
                attempt=attempt,
            )

        return wrapper

    return decorator


def outage_note(block_run_id: int) -> Optional[Dict]:
    """
    What a worker that gave up waiting wrote for this block run, if one did; its attempt
    says which run of the block it was.
    """
    try:
        with open(_note_path(block_run_id), encoding='utf-8') as file:
            return json.load(file)
    except Exception:
        return None


def clear_outage_note(block_run_id: int) -> None:
    try:
        os.remove(_note_path(block_run_id))
    except Exception:
        pass


def give_up(
    block_run_id: int,
    attempt: Optional[int],
    what: str,
    waited: float,
    error: BaseException,
) -> None:
    """Leaves the note the crash check reads; this attempt does not wait in this process again."""
    _given_up.add((block_run_id, attempt))
    try:
        path = _note_path(block_run_id)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w', encoding='utf-8') as file:
            json.dump(dict(
                attempt=attempt, what=what, waited=round(waited), error=_first_line(error),
            ), file)
    except Exception as note_error:
        logger.error(
            'The outage note of BlockRun %s was not written: %s', block_run_id, note_error,
        )


def notes_folder() -> str:
    """
    The folder of the outage notes. Finding the variables folder can read the database, so
    the last folder found is used while it is away; a worker finds it when its attempt
    starts.
    """
    global _notes_folder
    try:
        from mage_ai.settings.repo import get_variables_dir

        _notes_folder = os.path.join(get_variables_dir(), OUTAGES_FOLDER)
    except Exception:
        if _notes_folder is None:
            raise
    return _notes_folder


def _note_path(block_run_id: int) -> str:
    return os.path.join(notes_folder(), f'{int(block_run_id)}.json')


def _block_run(scheduler, block_uuid: str) -> Tuple[Optional[int], Optional[int]]:
    """
    The block run and attempt a callback records, without a query: the attempt this worker
    holds (attempt_fence), else the block run in the pipeline run's loaded block runs. A
    worker that reads its pipeline run fresh has not loaded them.
    """
    from mage_ai.orchestration import attempt_fence

    held = attempt_fence.held()
    if held is not None:
        return held
    try:
        state = sqlalchemy.inspect(scheduler.pipeline_run)
        loaded = state.attrs.block_runs.loaded_value
    except Exception:
        loaded = None
    if isinstance(loaded, list):
        for block_run in loaded:
            if getattr(block_run, 'block_uuid', None) == block_uuid:
                values = sqlalchemy.inspect(block_run).dict
                return values.get('id'), values.get('attempt')
    return None, None


def _first_line(error: BaseException) -> str:
    text = str(getattr(error, 'orig', None) or error).strip()
    return text.splitlines()[0] if text else type(error).__name__
