from abc import ABC, abstractmethod

from mage_ai.orchestration.pipeline_scheduler import (
    check_datasets,
    check_reports,
    check_sla,
    schedule_all,
)


class TimeTrigger(ABC):
    def __init__(self, trigger_interval: int = 10) -> None:
        self.trigger_interval = trigger_interval

    def run(self) -> None:
        from mage_ai.orchestration import scheduler_lease

        # Another host's scheduler runs this project: wait (scheduler_lease.py).
        if not scheduler_lease.may_schedule():
            return
        schedule_all()
        check_sla()
        check_datasets()
        check_reports()

    @abstractmethod
    def start(self) -> None:
        pass
