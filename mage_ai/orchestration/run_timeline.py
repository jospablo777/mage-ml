"""
A pipeline run's timeline: for each block run, the time it waited, sat in the queue and
ran, so a slow run says whether its blocks were slow or waited.

    ready      its upstream blocks were done (the run's start for a first block)
    queued     the scheduler handed it to a worker (block_run.queued_at)
    started    a worker began it
    completed  it ended

    waiting  = queued - ready      the scheduler held it: resources, concurrency,
                                   an approval, or the scheduler's own pace
    queued   = started - queued    no worker took it yet: worker slots, a process or pod
                                   to start
    running  = completed - started

A block run a fused stage claimed has no queued time: it starts as the block before it
ends. A phase that has not ended counts up to now. Times are seconds.
"""
from datetime import datetime, timezone
from typing import Dict, List, Optional

PHASES = ('waiting', 'queued', 'running')


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _seconds(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    if start is None or end is None:
        return None
    return round(max((end - start).total_seconds(), 0.0), 3)


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value else None


def _base_uuid(block_uuid: str) -> str:
    # Dynamic children (block:0) and data integration streams (block:stream:0) share
    # their block's upstream blocks.
    return block_uuid.split(':')[0]


def _status(value) -> str:
    return str(getattr(value, 'value', value) or 'unknown')


def waiting_reason(block_run) -> Optional[str]:
    """Why the scheduler held the block run, when it says so."""
    metrics = block_run.metrics or {}
    approval = metrics.get('approval') or {}
    if approval.get('requested_at'):
        decided = approval.get('decided_by')
        return (f'approval ({approval.get("status")}'
                + (f' by {decided}' if decided else '') + ')')
    if metrics.get('waiting'):
        return str(metrics['waiting'])
    return None


def timeline(pipeline_run, pipeline=None, now: Optional[datetime] = None) -> Dict:
    """The run's timeline (see the module's docstring), its blocks in start order."""
    now = _utc(now) or datetime.now(timezone.utc)
    run_created = _utc(pipeline_run.created_at)
    run_started = _utc(pipeline_run.started_at)
    run_completed = _utc(pipeline_run.completed_at)
    run_end = run_completed or now

    block_runs = list(pipeline_run.block_runs)
    completed_by_block: Dict[str, List[Optional[datetime]]] = {}
    for block_run in block_runs:
        completed_by_block.setdefault(_base_uuid(block_run.block_uuid), []).append(
            _utc(block_run.completed_at),
        )

    def upstream_of(block_uuid: str) -> List[str]:
        if pipeline is None:
            return []
        block = pipeline.get_block(_base_uuid(block_uuid))
        if block is None:
            return []
        return [u for u in (block.upstream_block_uuids or []) if u in completed_by_block]

    blocks = []
    for block_run in block_runs:
        queued = _utc(block_run.queued_at)
        started = _utc(block_run.started_at)
        completed = _utc(block_run.completed_at)
        upstream = upstream_of(block_run.block_uuid)
        if upstream:
            ends = [end for u in upstream for end in completed_by_block[u]]
            ready = max(ends) if ends and all(ends) else None
        else:
            ready = run_started
        if ready is not None and started is not None and ready > started:
            # A clock skew between the scheduler and a worker; it can't start early.
            ready = started
        end_of_wait = queued or started
        waiting = _seconds(ready, end_of_wait or (now if ready and not completed else None))
        queued_seconds = _seconds(queued, started or (now if queued and not completed else None))
        running = _seconds(started, completed or (now if started else None))
        blocks.append(dict(
            id=block_run.id,
            block_uuid=block_run.block_uuid,
            status=_status(block_run.status),
            upstream_block_uuids=upstream,
            ready_at=_iso(ready),
            queued_at=_iso(queued),
            started_at=_iso(started),
            completed_at=_iso(completed),
            waiting_seconds=waiting,
            queued_seconds=queued_seconds,
            running_seconds=running,
            waiting_reason=waiting_reason(block_run),
        ))
    blocks.sort(key=lambda b: (b['started_at'] or b['queued_at'] or b['ready_at'] or '9',
                               b['id']))

    totals = {
        f'{phase}_seconds': round(sum(b[f'{phase}_seconds'] or 0 for b in blocks), 3)
        for phase in PHASES
    }
    busy = _busy_seconds(
        [(b['started_at'], b['completed_at']) for b in blocks if b['started_at']], run_end,
    )
    duration = _seconds(run_started, run_end)
    slowest = max(blocks, key=lambda b: b['running_seconds'] or 0, default=None)
    longest_wait = max(
        blocks, key=lambda b: (b['waiting_seconds'] or 0) + (b['queued_seconds'] or 0),
        default=None,
    )
    return dict(
        pipeline_run_id=pipeline_run.id,
        pipeline_uuid=pipeline_run.pipeline_uuid,
        status=_status(pipeline_run.status),
        created_at=_iso(run_created),
        started_at=_iso(run_started),
        completed_at=_iso(run_completed),
        # Before its first block: the run waited for the scheduler or a concurrency limit.
        start_wait_seconds=_seconds(run_created, run_started),
        duration_seconds=duration,
        # Time with no block running, inside the run.
        idle_seconds=round(max((duration or 0) - busy, 0.0), 3) if duration else None,
        totals=totals,
        slowest_block=slowest['block_uuid'] if slowest and slowest['running_seconds'] else None,
        longest_wait_block=(
            longest_wait['block_uuid'] if longest_wait and (
                (longest_wait['waiting_seconds'] or 0) + (longest_wait['queued_seconds'] or 0)
            ) else None
        ),
        blocks=blocks,
    )


def _busy_seconds(spans: List, end: datetime) -> float:
    """Seconds covered by at least one span (started, completed), open spans up to end."""
    intervals = sorted(
        (datetime.fromisoformat(start), datetime.fromisoformat(stop) if stop else end)
        for start, stop in spans
    )
    busy, current_start, current_end = 0.0, None, None
    for start, stop in intervals:
        if current_end is None or start > current_end:
            if current_end is not None:
                busy += (current_end - current_start).total_seconds()
            current_start, current_end = start, stop
        else:
            current_end = max(current_end, stop)
    if current_end is not None:
        busy += (current_end - current_start).total_seconds()
    return busy


def summary(record: Dict) -> str:
    """One line per phase for logs and the command line."""
    totals = record['totals']
    parts = [
        f'Run {record["pipeline_run_id"]} of {record["pipeline_uuid"]}: '
        f'{record["status"]}, {short(record["duration_seconds"])}',
    ]
    if record['start_wait_seconds']:
        parts.append(f'started {short(record["start_wait_seconds"])} after it was created')
    parts.append(
        f'blocks waited {short(totals["waiting_seconds"])}, queued '
        f'{short(totals["queued_seconds"])}, ran {short(totals["running_seconds"])}'
    )
    if record['idle_seconds']:
        parts.append(f'no block ran for {short(record["idle_seconds"])}')
    return '; '.join(parts) + '.'


def short(seconds: Optional[float]) -> str:
    if seconds is None:
        return 'not yet'
    if seconds < 60:
        return f'{seconds:.1f} s'
    if seconds < 3600:
        return f'{seconds / 60:.1f} min'
    return f'{seconds / 3600:.1f} h'
