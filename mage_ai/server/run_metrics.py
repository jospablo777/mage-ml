"""
Pipeline and block run metrics for Prometheus, read from the database at each scrape.

Runs execute in the scheduler and in worker processes, on any replica, so counters kept in
the web server's process would miss them; /metrics had server metrics only (upstream
#5196). The database holds every run of the project's triggers.

Queues: how many runs and block runs wait now and how long the oldest has waited; and,
over the block runs that ended in the last MAGE_RUN_METRICS_WINDOW_SECONDS (3600), the
median, 95th percentile and longest time each block sat in the queue and ran
(run_timeline.py has the phases).
"""
import math
import os
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator, List, Tuple

from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector
from sqlalchemy import func

from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.schedules import (
    BlockRun,
    PipelineRun,
    PipelineSchedule,
)


def _status(value) -> str:
    return getattr(value, 'value', value) or 'unknown'


class RunMetricsCollector(Collector):
    @safe_db_query
    def collect(self) -> Iterator[GaugeMetricFamily]:
        schedule_ids: List[int] = [
            schedule_id for (schedule_id,) in
            PipelineSchedule.repo_query.with_entities(PipelineSchedule.id).all()
        ]
        in_project = PipelineRun.pipeline_schedule_id.in_(schedule_ids)

        runs = GaugeMetricFamily(
            'mage_pipeline_runs',
            'Pipeline runs of the project by pipeline and status.',
            labels=['pipeline', 'status'],
        )
        for pipeline, status, count in (
            PipelineRun.select(PipelineRun.pipeline_uuid, PipelineRun.status,
                               func.count(PipelineRun.id))
            .filter(in_project)
            .group_by(PipelineRun.pipeline_uuid, PipelineRun.status)
            .all()
        ):
            runs.add_metric([pipeline, _status(status)], count)
        yield runs

        blocks = GaugeMetricFamily(
            'mage_block_runs',
            'Block runs of the project by pipeline, block and status.',
            labels=['pipeline', 'block', 'status'],
        )
        for pipeline, block, status, count in (
            BlockRun.select(PipelineRun.pipeline_uuid, BlockRun.block_uuid, BlockRun.status,
                            func.count(BlockRun.id))
            .join(PipelineRun, PipelineRun.id == BlockRun.pipeline_run_id)
            .filter(in_project)
            .group_by(PipelineRun.pipeline_uuid, BlockRun.block_uuid, BlockRun.status)
            .all()
        ):
            blocks.add_metric([pipeline, block, _status(status)], count)
        yield blocks

        duration = GaugeMetricFamily(
            'mage_pipeline_run_last_duration_seconds',
            'Seconds the last completed run of each pipeline took.',
            labels=['pipeline'],
        )
        success = GaugeMetricFamily(
            'mage_pipeline_run_last_success_timestamp_seconds',
            'When the last completed run of each pipeline ended, as a Unix time.',
            labels=['pipeline'],
        )
        latest = (
            PipelineRun.select(PipelineRun.pipeline_uuid,
                               func.max(PipelineRun.completed_at).label('completed_at'))
            .filter(in_project, PipelineRun.status == PipelineRun.PipelineRunStatus.COMPLETED)
            .group_by(PipelineRun.pipeline_uuid)
            .subquery()
        )
        for pipeline, started_at, completed_at in (
            PipelineRun.select(PipelineRun.pipeline_uuid, PipelineRun.started_at,
                               PipelineRun.completed_at)
            .join(latest, (latest.c.pipeline_uuid == PipelineRun.pipeline_uuid)
                  & (latest.c.completed_at == PipelineRun.completed_at))
            .filter(in_project)
            .all()
        ):
            if completed_at is None:
                continue
            success.add_metric([pipeline], _timestamp(completed_at))
            if started_at is not None:
                duration.add_metric(
                    [pipeline], max(_timestamp(completed_at) - _timestamp(started_at), 0),
                )
        yield duration
        yield success
        yield from self.__queues(in_project)

    def __queues(self, in_project) -> Iterator[GaugeMetricFamily]:
        now = datetime.now(timezone.utc)

        waiting = GaugeMetricFamily(
            'mage_pipeline_runs_waiting',
            'Pipeline runs created and not started yet, by pipeline.',
            labels=['pipeline'],
        )
        oldest_run = GaugeMetricFamily(
            'mage_pipeline_run_oldest_waiting_seconds',
            'Seconds the oldest pipeline run not started yet has waited, by pipeline.',
            labels=['pipeline'],
        )
        for pipeline, count, oldest in (
            PipelineRun.select(PipelineRun.pipeline_uuid, func.count(PipelineRun.id),
                               func.min(PipelineRun.created_at))
            .filter(in_project, PipelineRun.status == PipelineRun.PipelineRunStatus.INITIAL)
            .group_by(PipelineRun.pipeline_uuid)
            .all()
        ):
            waiting.add_metric([pipeline], count)
            if oldest is not None:
                oldest_run.add_metric([pipeline], max(now.timestamp() - _timestamp(oldest), 0))
        yield waiting
        yield oldest_run

        queued = GaugeMetricFamily(
            'mage_block_runs_queued',
            'Block runs handed to a worker and not started yet, by pipeline.',
            labels=['pipeline'],
        )
        oldest_block = GaugeMetricFamily(
            'mage_block_run_oldest_queued_seconds',
            'Seconds the oldest queued block run has waited for a worker, by pipeline.',
            labels=['pipeline'],
        )
        for pipeline, count, oldest in (
            BlockRun.select(PipelineRun.pipeline_uuid, func.count(BlockRun.id),
                            func.min(BlockRun.queued_at))
            .join(PipelineRun, PipelineRun.id == BlockRun.pipeline_run_id)
            .filter(in_project, BlockRun.status == BlockRun.BlockRunStatus.QUEUED,
                    PipelineRun.status == PipelineRun.PipelineRunStatus.RUNNING)
            .group_by(PipelineRun.pipeline_uuid)
            .all()
        ):
            queued.add_metric([pipeline], count)
            if oldest is not None:
                oldest_block.add_metric([pipeline],
                                        max(now.timestamp() - _timestamp(oldest), 0))
        yield queued
        yield oldest_block

        window = _window_seconds()
        queue_seconds = GaugeMetricFamily(
            'mage_block_run_queue_seconds',
            f'Seconds block runs that ended in the last {window} s waited for a worker: '
            'median, 95th percentile and longest.',
            labels=['pipeline', 'block', 'quantile'],
        )
        run_seconds = GaugeMetricFamily(
            'mage_block_run_run_seconds',
            f'Seconds block runs that ended in the last {window} s ran: median, 95th '
            'percentile and longest.',
            labels=['pipeline', 'block', 'quantile'],
        )
        ended = GaugeMetricFamily(
            'mage_block_runs_ended_in_window',
            f'Block runs that ended in the last {window} s, by pipeline and block.',
            labels=['pipeline', 'block'],
        )
        samples: Dict[Tuple[str, str], Tuple[List[float], List[float]]] = {}
        for pipeline, block_uuid, queued_at, started_at, completed_at in (
            BlockRun.select(PipelineRun.pipeline_uuid, BlockRun.block_uuid,
                            BlockRun.queued_at, BlockRun.started_at, BlockRun.completed_at)
            .join(PipelineRun, PipelineRun.id == BlockRun.pipeline_run_id)
            .filter(in_project, BlockRun.completed_at >= now - timedelta(seconds=window),
                    BlockRun.started_at.isnot(None))
            .all()
        ):
            # Dynamic children (block:0) are their block: one series per block.
            key = (pipeline, str(block_uuid).split(':')[0])
            queue, run = samples.setdefault(key, ([], []))
            started = _timestamp(started_at)
            if queued_at is not None:
                queue.append(max(started - _timestamp(queued_at), 0.0))
            run.append(max(_timestamp(completed_at) - started, 0.0))
        for (pipeline, block), (queue, run) in sorted(samples.items()):
            ended.add_metric([pipeline, block], len(run))
            for family, values in ((queue_seconds, queue), (run_seconds, run)):
                for quantile, value in _quantiles(values):
                    family.add_metric([pipeline, block, quantile], value)
        yield queue_seconds
        yield run_seconds
        yield ended


def _window_seconds() -> int:
    try:
        return max(int(os.getenv('MAGE_RUN_METRICS_WINDOW_SECONDS') or 3600), 60)
    except ValueError:
        return 3600


def _quantiles(values: List[float]) -> List[Tuple[str, float]]:
    """The median, the 95th percentile (nearest rank) and the largest value."""
    if not values:
        return []
    ordered = sorted(values)

    def rank(share: float) -> float:
        return ordered[min(max(math.ceil(share * len(ordered)) - 1, 0), len(ordered) - 1)]

    return [('0.5', round(rank(0.5), 3)), ('0.95', round(rank(0.95), 3)),
            ('1', round(ordered[-1], 3))]


def _timestamp(value) -> float:
    from mage_ai.shared.dates import as_utc

    return as_utc(value).timestamp()


def register(registry=None) -> RunMetricsCollector:
    from prometheus_client import REGISTRY

    collector = RunMetricsCollector()
    (registry or REGISTRY).register(collector)
    return collector
