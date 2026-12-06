"""
Approval steps: a block that waits for a person before it runs. A block's approval is
configuration.approval:

    approval:
      message: Load the new prices into production?   # in the notification and the run page
      timeout: 24h                                     # how long the run waits
      on_timeout: reject                               # or approve

When the block's upstream blocks are done, its run waits instead of starting: the block
run's metrics hold {'approval': {'status': 'pending', 'requested_at': ...}}, and the
pipeline's notifications go out once with the run's link. Someone approves or rejects it
(the run page, PUT /api/block_run_approvals/<block run id>, or `mage approve`); the
decision, who made it and the comment stay in the metrics and in the audit log of API
writes. Approved, the block runs; rejected, it fails with the reason, and the run fails as
for any failed block (the blocks after it do not run). Past the timeout, on_timeout
decides, recorded as `timeout`. A block with an approval step runs alone, outside fused
chains.

Triggered runs wait; notebook runs and `mage run` run the block without asking.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional

CONFIG_KEY = 'approval'
PENDING, APPROVED, REJECTED = 'pending', 'approved', 'rejected'


class ApprovalError(Exception):
    pass


@dataclass
class Approval:
    message: str
    timeout: float
    on_timeout: str


def approval_of(block) -> Optional[Approval]:
    """The block's approval step, None without one; ApprovalError for a wrong setting."""
    from mage_ai.orchestration.monitors import MonitorError, parse_duration

    raw = (getattr(block, 'configuration', None) or {}).get(CONFIG_KEY)
    if raw in (None, False, {}):
        return None
    if raw is True:
        raw = {}
    if not isinstance(raw, dict) or set(raw) - {'message', 'timeout', 'on_timeout'}:
        raise ApprovalError(
            f'The approval of block {block.uuid} takes message, timeout and on_timeout.'
        )
    on_timeout = raw.get('on_timeout', 'reject')
    if on_timeout not in ('reject', 'approve'):
        raise ApprovalError(f'The approval on_timeout of block {block.uuid} is reject or approve.')
    try:
        timeout = parse_duration(raw.get('timeout', '24h'), f'The approval timeout of {block.uuid}')
    except MonitorError as error:
        raise ApprovalError(str(error))
    return Approval(
        message=str(raw.get('message') or f'Run block {block.uuid}?'),
        timeout=timeout,
        on_timeout=on_timeout,
    )


def _now() -> datetime:
    return datetime.now(timezone.utc)


def state(block_run) -> Dict:
    return dict((block_run.metrics or {}).get(CONFIG_KEY) or {})


def _save(block_run, approval_state: Dict) -> None:
    metrics = dict(block_run.metrics or {})
    metrics[CONFIG_KEY] = approval_state
    block_run.update(metrics=metrics)


def _notify(pipeline, pipeline_run, block_run, approval: Approval) -> None:
    from mage_ai.orchestration.notification.config import NotificationConfig
    from mage_ai.orchestration.notification.sender import NotificationSender
    from mage_ai.shared.hash import merge_dict

    try:
        sender = NotificationSender(NotificationConfig.load(config=merge_dict(
            pipeline.repo_config.notification_config,
            pipeline.notification_config,
        )))
        sender.send(
            title=f'Approval needed: {pipeline.uuid} / {block_run.block_uuid}',
            summary=(
                f'{approval.message} Pipeline run {pipeline_run.id} of {pipeline.uuid} waits '
                f'for an approval of block {block_run.block_uuid}.'
            ),
            details=(
                f'Approve or reject it on the run page (pipelines/{pipeline.uuid}/runs/'
                f'{pipeline_run.id}) or with: mage approve <project> {block_run.id} '
                '[--reject] [--comment ...]'
            ),
        )
    except Exception:
        pass


def gate(pipeline, pipeline_run, block_run, block) -> bool:
    """
    Whether a block run whose upstream blocks are done may start. Without an approval
    step, yes. With one: asks once (pending), waits, and lets it start once approved;
    a rejection or a timeout that rejects fails the block run.
    """
    from mage_ai.orchestration.db.models.schedules import BlockRun

    try:
        approval = approval_of(block)
    except ApprovalError as error:
        _save(block_run, dict(status=REJECTED, decided_by='settings', reason=str(error),
                              decided_at=_now().isoformat(timespec='seconds')))
        block_run.update(status=BlockRun.BlockRunStatus.FAILED)
        return False
    if approval is None:
        return True
    current = state(block_run)
    status = current.get('status')
    if status == APPROVED:
        return True
    if status == REJECTED:
        if block_run.status != BlockRun.BlockRunStatus.FAILED:
            block_run.update(status=BlockRun.BlockRunStatus.FAILED)
        return False
    if status is None:
        _save(block_run, dict(
            status=PENDING, message=approval.message,
            requested_at=_now().isoformat(timespec='seconds'),
            timeout_seconds=approval.timeout, on_timeout=approval.on_timeout,
        ))
        _notify(pipeline, pipeline_run, block_run, approval)
        return False
    requested = datetime.fromisoformat(current['requested_at'])
    if (_now() - requested).total_seconds() < approval.timeout:
        return False
    decide(block_run, approval.on_timeout, 'timeout',
           f'No decision within {int(approval.timeout)} s.')
    return approval.on_timeout == 'approve'


def _lock_and_reload(block_run) -> None:
    """
    Takes the block run's row for this transaction and reads it again: two decisions at
    once (two people, or a person and the scheduler's timeout) each read it pending and the
    last one written won, leaving the decision and the block run's status disagreeing
    (I-905). A no-op UPDATE takes the row's write lock on SQLite, PostgreSQL and SQL Server
    alike; the second decision waits for the first to commit and then finds it decided.
    """
    from sqlalchemy import update

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import BlockRun

    session = db_connection.session
    session.execute(
        update(BlockRun).where(BlockRun.id == block_run.id).values(status=BlockRun.status),
    )
    session.refresh(block_run)


def decide(block_run, decision: str, actor: str, comment: str = '') -> Dict:
    """Approves or rejects a pending block run; returns its approval state."""
    from mage_ai.orchestration.db import db_connection

    if decision not in ('approve', 'reject'):
        raise ApprovalError('The decision is approve or reject.')
    try:
        _lock_and_reload(block_run)
        return _decide(block_run, decision, actor, comment)
    except Exception:
        db_connection.session.rollback()
        raise


def _decide(block_run, decision: str, actor: str, comment: str) -> Dict:
    from mage_ai.orchestration.db.models.schedules import BlockRun

    current = state(block_run)
    if current.get('status') != PENDING:
        raise ApprovalError(
            f'Block run {block_run.id} does not wait for an approval'
            + (f' (it was {current["status"]} by {current.get("decided_by")})'
               if current.get('status') else '') + '.'
        )
    current.update(
        status=APPROVED if decision == 'approve' else REJECTED,
        decided_by=actor,
        decided_at=_now().isoformat(timespec='seconds'),
        comment=comment or '',
    )
    _save(block_run, current)
    if decision == 'reject':
        block_run.update(status=BlockRun.BlockRunStatus.FAILED)
    return current


def pending(pipeline_uuid: Optional[str] = None) -> List:
    """The block runs that wait for an approval, newest first."""
    from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun

    query = BlockRun.query.join(PipelineRun, PipelineRun.id == BlockRun.pipeline_run_id).filter(
        BlockRun.status == BlockRun.BlockRunStatus.INITIAL,
        PipelineRun.status == PipelineRun.PipelineRunStatus.RUNNING,
    )
    if pipeline_uuid:
        query = query.filter(PipelineRun.pipeline_uuid == pipeline_uuid)
    return [b for b in query.order_by(BlockRun.id.desc()).all()
            if state(b).get('status') == PENDING]
