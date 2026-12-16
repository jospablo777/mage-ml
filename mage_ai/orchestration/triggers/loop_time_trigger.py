import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

from mage_ai.orchestration.triggers.time_trigger import TimeTrigger
from mage_ai.settings import SCHEDULER_TRIGGER_INTERVAL

logger = logging.getLogger(__name__)

# Seconds between scheduler runs at least, when jobs finish often.
MIN_TRIGGER_INTERVAL = 1
# Seconds between checks for finished jobs while the scheduler waits.
FINISHED_JOBS_POLL_INTERVAL = 0.25
# Seconds after a trigger's due time the scheduler wakes, so the occurrence is due by then.
WAKE_MARGIN_SECONDS = 0.05


def wakeups_enabled() -> bool:
    return os.getenv('MAGE_SCHEDULER_WAKEUPS', 'on').lower() not in ('0', 'off', 'false')


def seconds_to_next_due() -> Optional[float]:
    """
    Seconds until the earliest next occurrence of the project's active time triggers, or
    None (no such trigger, or an error: the scheduler then waits its interval as before).
    Triggers with a landing time are left out: their runs start ahead of the occurrence by
    the runs' average duration, which the interval keeps covering.
    """
    try:
        from mage_ai.data_preparation.models.triggers import ScheduleType
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        now = datetime.now(timezone.utc)
        earliest = None
        for schedule in PipelineSchedule.active_schedules():
            if schedule.schedule_type != ScheduleType.TIME or schedule.landing_time_enabled():
                continue
            try:
                due = schedule.next_execution_date()
            except Exception:  # one trigger's bad cron must not stop the others
                continue
            if due is None:
                continue
            if due.tzinfo is None:
                due = due.replace(tzinfo=timezone.utc)
            seconds = (due - now).total_seconds()
            if seconds > 0 and (earliest is None or seconds < earliest):
                earliest = seconds
        return earliest
    except Exception:
        logger.debug('Could not work out the next trigger occurrence.', exc_info=True)
        return None


class LoopTimeTrigger(TimeTrigger):
    def __init__(self, trigger_interval=SCHEDULER_TRIGGER_INTERVAL) -> None:
        super().__init__(trigger_interval)

    def start(self) -> None:
        from mage_ai.shared import memory_release

        # The scheduler runs for months: what a pass freed goes back to the system (L-212).
        releaser = memory_release.Releaser()
        while True:
            self.last_run_time = time.monotonic()
            self.run()
            releaser.maybe()
            self.wait()

    def wait(self) -> None:
        """
        Waits for the next scheduler run, which comes early when a job finishes (the block
        runs downstream of a finished one start then: they waited up to
        SCHEDULER_TRIGGER_INTERVAL, 10 seconds) or when a trigger's next occurrence is due
        (a run started up to 10 seconds after its time; SCHEDULER_RUST.md step D). Both
        only shorten the wait: never sooner than MIN_TRIGGER_INTERVAL after the last run,
        never later than the interval.
        """
        from mage_ai.orchestration.job_manager import get_job_manager

        job_manager = get_job_manager()
        deadline = self.last_run_time + self.trigger_interval
        earliest = self.last_run_time + MIN_TRIGGER_INTERVAL
        if wakeups_enabled():
            due = seconds_to_next_due()
            if due is not None:
                wake = time.monotonic() + due + WAKE_MARGIN_SECONDS
                deadline = min(deadline, max(earliest, wake))
        while True:
            now = time.monotonic()
            if now >= deadline:
                return
            if now >= earliest and job_manager is not None and job_manager.jobs_finished():
                return
            time.sleep(min(FINISHED_JOBS_POLL_INTERVAL, deadline - now))
