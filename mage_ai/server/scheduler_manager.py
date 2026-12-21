import multiprocessing
import sys
import time
import traceback
from contextlib import nullcontext

from mage_ai.orchestration.db.database_manager import database_manager
from mage_ai.orchestration.db.process import create_process
from mage_ai.server.logger import Logger
from mage_ai.services.newrelic import initialize_new_relic
from mage_ai.settings import (
    SENTRY_DSN,
    SENTRY_SERVER_NAME,
    SENTRY_TRACES_SAMPLE_RATE,
    SERVER_LOGGING_FORMAT,
    SERVER_VERBOSITY,
)
from mage_ai.shared.enum import StrEnum
from mage_ai.shared.logger import set_logging_format
from mage_ai.shared.processes import exit_with_parent, stop_on_terminate

SCHEDULER_AUTO_RESTART_INTERVAL = 20_000  # in milliseconds
SCHEDULER_STOP_TIMEOUT_SECONDS = 15

logger = Logger().new_server_logger(__name__)


def hold_scheduler_lock(path: str = None):
    """
    One scheduler per project without Redis (I-889). Two servers on one project and
    database (a second `mage start`, two containers on one volume) each saw the other's
    running block as interrupted and ran it again, every tick: the block never finished.
    Several schedulers need Redis (REDIS_URL), which coordinates them; without it a second
    scheduler waits here, says why once, and takes over when the first one stops. Returns
    the open lock file, held for the life of the process; None with Redis.
    """
    import errno
    import fcntl
    import os

    from mage_ai.settings.repo import get_variables_dir
    from mage_ai.settings.server import HOSTNAME, REDIS_URL

    if REDIS_URL:
        return None
    path = path or os.path.join(get_variables_dir(), '.scheduler.lock')
    handle = None
    said = False
    while handle is None:
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            handle = open(path, 'a+', encoding='utf-8')
        except OSError as error:
            # A full disk under MAGE_DATA_DIR stopped the scheduler with a traceback; it
            # waits for space instead, and says so once.
            if error.errno != errno.ENOSPC:
                raise
            if not said:
                said = True
                logger.error(
                    f'The scheduler cannot start: the disk is full ({path}). It tries again '
                    'every 30 seconds; free space under MAGE_DATA_DIR.')
            time.sleep(30)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.seek(0)
        holder = handle.read().strip() or 'another process'
        logger.error(
            f'Another MageML scheduler runs on this project ({holder}). This one waits and '
            'schedules nothing until it stops: two schedulers without Redis run each block '
            'over and over. Stop the other server, or set REDIS_URL to run several.'
        )
        fcntl.flock(handle, fcntl.LOCK_EX)
        logger.info('The other scheduler stopped; this one schedules now.')
    handle.seek(0)
    handle.truncate()
    handle.write(f'pid {os.getpid()} on {HOSTNAME or "this host"}\n')
    handle.flush()
    return handle


def run_scheduler():
    from mage_ai.orchestration.job_manager import get_job_manager
    from mage_ai.orchestration.triggers.loop_time_trigger import LoopTimeTrigger

    # Held until the process ends; the kernel releases it if the process dies.
    scheduler_lock = hold_scheduler_lock()  # noqa: F841
    job_manager = get_job_manager()
    lease = None

    def stop_jobs():
        if job_manager is not None:
            job_manager.stop()
        # A waiting scheduler on another host takes over at its next check.
        if lease is not None:
            lease.release()

    # The scheduler stops its block runs and exits with the web server: one left behind
    # kept running pipelines next to the scheduler of the next server.
    stop_on_terminate(stop_jobs)
    exit_with_parent(stop_jobs)

    sentry_dsn = SENTRY_DSN
    if sentry_dsn:
        import sentry_sdk

        sentry_sdk.init(
            sentry_dsn,
            traces_sample_rate=SENTRY_TRACES_SAMPLE_RATE,
            server_name=SENTRY_SERVER_NAME,
            # Frames of block code hold DataFrames; their values would be sent.
            include_local_variables=False,
        )
    (enable_new_relic, application) = initialize_new_relic()
    migration_task = nullcontext()
    if enable_new_relic:
        import newrelic.agent

        migration_task = newrelic.agent.BackgroundTask(
            application, name='db-migration', group='Task',
        )
    from mage_ai.orchestration.db.newer_database import NewerDatabase

    try:
        with migration_task:
            database_manager.run_migrations()
    except NewerDatabase as error:
        # The scheduler would run triggers with code older than the schema (L-298).
        sys.stderr.write(f'{error}\n')
        sys.exit(1)
    except Exception:
        traceback.print_exc()

    set_logging_format(
        logging_format=SERVER_LOGGING_FORMAT,
        level=SERVER_VERBOSITY,
    )

    # One scheduler per project across hosts without Redis, after the migrations made its
    # table (scheduler_lease.py); the file lock above covers this host.
    from mage_ai.orchestration import scheduler_lease

    lease = scheduler_lease.start()

    try:
        if job_manager is not None:
            job_manager.start()
        LoopTimeTrigger().start()
    except Exception as e:
        if job_manager is not None:
            job_manager.stop()
        logger.exception('Failed to run scheduler.')
        raise e


class SchedulerManager:
    """
    Singleton class to manage scheduler process.
    """

    class SchedulerStatus(StrEnum):
        RUNNING = 'running'
        STOPPED = 'stopped'

    def __init__(self):
        self.scheduler_process: multiprocessing.Process = None
        self.status = self.SchedulerStatus.STOPPED

    @property
    def is_alive(self):
        return self.scheduler_process is not None and self.scheduler_process.is_alive()

    def get_scheduler_pid(self):
        if not self.scheduler_process:
            return None
        try:
            return self.scheduler_process.pid
        except Exception:
            traceback.print_exc()
            return None

    def get_status(self, auto_restart: bool = False):
        if auto_restart and self.status == self.SchedulerStatus.RUNNING and not self.is_alive:
            logger.info('Restarting pipeline scheduler.')
            self.start_scheduler()
        if self.is_alive:
            return SchedulerManager.SchedulerStatus.RUNNING
        return SchedulerManager.SchedulerStatus.STOPPED

    def start_scheduler(self, foreground: bool = False):
        logger.info('Start scheduler.')
        if self.is_alive:
            return

        proc = create_process(target=run_scheduler)
        proc.start()
        self.scheduler_process = proc
        self.status = self.SchedulerStatus.RUNNING
        if foreground:
            while True:
                check_scheduler_status()
                time.sleep(SCHEDULER_AUTO_RESTART_INTERVAL / 1000)

    def stop_scheduler(self):
        from mage_ai.orchestration.job_manager import get_job_manager

        job_manager = get_job_manager()

        logger.info('Stop scheduler.')
        if self.is_alive:
            # SIGTERM: the scheduler stops its block runs, then exits.
            self.scheduler_process.terminate()
            self.scheduler_process.join(SCHEDULER_STOP_TIMEOUT_SECONDS)
            if self.scheduler_process.is_alive():
                self.scheduler_process.kill()
                self.scheduler_process.join()
            if job_manager is not None:
                job_manager.stop()
            self.scheduler_process = None
            self.status = self.SchedulerStatus.STOPPED


scheduler_manager = SchedulerManager()


def check_scheduler_status():
    status = scheduler_manager.get_status(auto_restart=True)
    logger.info(f'Scheduler status: {status}.')
