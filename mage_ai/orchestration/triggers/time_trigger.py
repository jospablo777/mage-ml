import logging
from abc import ABC, abstractmethod

from mage_ai.orchestration.pipeline_scheduler import (
    check_datasets,
    check_reports,
    check_sla,
    schedule_all,
)

logger = logging.getLogger(__name__)


class TimeTrigger(ABC):
    def __init__(self, trigger_interval: int = 10) -> None:
        self.trigger_interval = trigger_interval

    def run(self) -> None:
        from mage_ai.orchestration import scheduler_lease

        # Another host's scheduler runs this project: wait (scheduler_lease.py).
        if not scheduler_lease.may_schedule():
            return
        # Each step on its own: an error ended the scheduler process, and the steps after
        # it never ran, such as the dataset and report checks after an SLA check that
        # failed on one trigger (L-254).
        for step in (schedule_all, check_sla, check_datasets, check_reports):
            try:
                step()
            except Exception:
                logger.exception(f'The scheduler step {step.__name__} failed; the next '
                                 'pass runs it again.')

    @abstractmethod
    def start(self) -> None:
        pass
