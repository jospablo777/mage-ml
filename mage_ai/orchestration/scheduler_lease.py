"""
One scheduler per project across hosts without Redis (SCHEDULER_RUST.md 7f).

Two schedulers on one database without Redis each took the other's running block runs for
lost ones and ran them again (I-889). The file lock in the project's data folder covers
schedulers on one host; across hosts (two replicas of a deployment on one database) the
lease is a row in the database:

- the holder bumps the row's version every HEARTBEAT_SECONDS, from a thread of its own, so
  a long pass does not let it lapse; when the bump updates no row, another scheduler took
  the lease and this one stops scheduling;
- another scheduler takes the lease over only when (holder, version) has not changed for
  TTL_SECONDS by its own clock, with an update that names the pair it saw, so hosts' clocks
  are never compared and two contenders cannot both win;
- a clean stop deletes the row, and a waiting scheduler takes over at its next check;
- the holder schedules only while its last bump is younger than half the TTL: one that
  cannot reach the row stops before another may take it over.

With REDIS_URL set, several schedulers run together as before; MAGE_SCHEDULER_LEASE=off
turns the lease off.
"""
import logging
import os
import socket
import threading
import time
import uuid
from typing import Optional, Tuple

from sqlalchemy import delete, insert, select, update
from sqlalchemy.exc import IntegrityError

logger = logging.getLogger(__name__)

TTL_SECONDS = float(os.getenv('MAGE_SCHEDULER_LEASE_TTL_SECONDS', '30') or 30)
HEARTBEAT_SECONDS = max(1.0, TTL_SECONDS / 6)


def enabled() -> bool:
    from mage_ai.settings.server import REDIS_URL

    if REDIS_URL:
        return False
    return os.getenv('MAGE_SCHEDULER_LEASE', 'on').lower() not in ('0', 'off', 'false')


def project_key() -> str:
    """The project's uuid, so hosts that mount it at other paths agree; else its path."""
    try:
        from mage_ai.data_preparation.repo_manager import get_project_uuid

        found = get_project_uuid()
        if found:
            return str(found)[:255]
    except Exception:
        pass
    from mage_ai.settings.repo import get_repo_path

    return os.path.realpath(get_repo_path())[-255:]


class SchedulerLease:
    def __init__(self, project: str, clock=time.monotonic):
        self.project = project
        self.me = f'{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}'[:255]
        self.clock = clock
        self.held = False
        # When this scheduler last bumped or took the row, by its own clock.
        self._renewed_at: Optional[float] = None
        # The other holder's (holder, version) last seen, and when it was first seen so.
        self._seen: Optional[Tuple[str, int]] = None
        self._seen_at = 0.0
        self._said_waiting = False
        self._thread = None
        self._stop = threading.Event()

    # -- one step, on the calling thread's database session --------------------------------

    def renew(self) -> bool:
        """Holds the lease, takes it over, or says who has it; True while held."""
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.schedules import SchedulerLease as Row

        session = db_connection.session
        table = Row.__table__
        try:
            if self.held:
                bumped = session.execute(
                    update(table)
                    .where(table.c.project == self.project, table.c.holder == self.me)
                    .values(version=table.c.version + 1)
                ).rowcount
                session.commit()
                if bumped == 1:
                    self._renewed_at = self.clock()
                    return True
                self.held = False
                logger.error(
                    'Another MageML scheduler took over this project (it did not hear from '
                    'this one for %.0f s); this one stops scheduling.', TTL_SECONDS)
            row = session.execute(
                select(table.c.holder, table.c.version).where(table.c.project == self.project)
            ).first()
            session.commit()
            if row is None:
                try:
                    session.execute(insert(table).values(
                        project=self.project, holder=self.me, version=1))
                    session.commit()
                except IntegrityError:
                    session.rollback()
                    return False
                return self._took('the project had no scheduler')
            holder, version = row
            if holder == self.me:
                self.held = True
                self._renewed_at = self.clock()
                return True
            now = self.clock()
            if _gone_from_this_host(holder):
                # Killed on this host (out of memory, kill -9) and restarted: no need to wait
                # for its lease to lapse.
                return self._take_over(session, table, holder, version,
                                       'its process on this host is gone')
            if self._seen != (holder, version):
                self._seen, self._seen_at = (holder, version), now
                if not self._said_waiting:
                    self._said_waiting = True
                    logger.error(
                        'Another MageML scheduler runs this project (%s). This one waits and '
                        'schedules nothing while it runs: two schedulers without Redis run '
                        'each block over and over. Set REDIS_URL to run several.', holder)
                return False
            if now - self._seen_at < TTL_SECONDS:
                return False
            return self._take_over(session, table, holder, version,
                                   f'{holder} stopped answering for {TTL_SECONDS:.0f} s')
        except Exception:
            session.rollback()
            logger.exception('The scheduler lease could not be read or renewed.')
            return self.current()

    def _take_over(self, session, table, holder: str, version: int, why: str) -> bool:
        # Names the (holder, version) seen: of two contenders, one updates the row.
        taken = session.execute(
            update(table)
            .where(table.c.project == self.project, table.c.holder == holder,
                   table.c.version == version)
            .values(holder=self.me, version=table.c.version + 1)
        ).rowcount
        session.commit()
        if taken != 1:
            return False
        return self._took(why)

    def current(self) -> bool:
        """
        Held and bumped within half the TTL. A holder whose bumps fail (the database cut
        off, a lock) kept scheduling, and another host took the lease over after the TTL:
        two schedulers ran each block (I-889's failure).
        """
        return (
            self.held
            and self._renewed_at is not None
            and self.clock() - self._renewed_at < TTL_SECONDS / 2
        )

    def _took(self, why: str) -> bool:
        self.held = True
        self._renewed_at = self.clock()
        self._seen = None
        self._said_waiting = False
        logger.info('This MageML scheduler runs the project now (%s).', why)
        return True

    def release(self) -> None:
        """On a clean stop: another scheduler takes over at its next check."""
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.schedules import SchedulerLease as Row

        self._stop.set()
        if not self.held:
            return
        session = db_connection.session
        table = Row.__table__
        try:
            session.execute(delete(table).where(
                table.c.project == self.project, table.c.holder == self.me))
            session.commit()
        except Exception:
            session.rollback()
        self.held = False

    # -- the heartbeat ----------------------------------------------------------------------

    def start(self) -> None:
        """Renews the lease every HEARTBEAT_SECONDS on a thread of its own."""
        from mage_ai.orchestration.db import db_connection

        def beat():
            while not self._stop.is_set():
                self.renew()
                self._stop.wait(HEARTBEAT_SECONDS)
            db_connection.session.remove()

        self.renew()
        self._thread = threading.Thread(target=beat, name='mage-scheduler-lease', daemon=True)
        self._thread.start()


def _gone_from_this_host(holder: str) -> bool:
    """A holder on this host whose process no longer exists. A reused pid reads as alive,
    so the lease is then waited out: the safe way."""
    try:
        host, pid, _ = holder.rsplit(':', 2)
        if host != socket.gethostname():
            return False
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return True
    except (ValueError, PermissionError, OSError):
        return False
    return False


_lease: Optional[SchedulerLease] = None


def start() -> Optional[SchedulerLease]:
    """The scheduler process's lease, started; None when it is off (Redis, or turned off)."""
    global _lease
    if not enabled():
        return None
    _lease = SchedulerLease(project_key())
    _lease.start()
    return _lease


def may_schedule() -> bool:
    """Whether this scheduler runs passes: always without a lease."""
    return _lease is None or _lease.current()


def live_holder(sample_seconds: Optional[float] = None, say=None) -> Optional[str]:
    """
    The scheduler that holds the project's lease now, or None. A holder on this host is
    alive while its process is; one elsewhere while it bumps the lease's version within two
    heartbeats, which this waits out: say(seconds, holder) is told first, so a caller can
    log the wait. For what must not run beside a scheduler (mage db repoint, re-pointing a
    moved project's rows at start). None when the lease is off (Redis): peers are not seen.
    """
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import SchedulerLease as Row

    if not enabled():
        return None
    project = project_key()
    row = Row.query.filter(Row.project == project).first()
    if row is None:
        return None
    holder, version = row.holder, row.version
    try:
        host = holder.rsplit(':', 2)[0]
    except (AttributeError, ValueError):
        host = None
    if host == socket.gethostname():
        return None if _gone_from_this_host(holder) else holder
    seconds = HEARTBEAT_SECONDS * 2 + 1 if sample_seconds is None else sample_seconds
    if say is not None:
        say(seconds, holder)
    time.sleep(seconds)
    db_connection.session.expire_all()
    again = Row.query.filter(Row.project == project).first()
    if again is not None and (again.holder != holder or again.version != version):
        return again.holder
    return None
