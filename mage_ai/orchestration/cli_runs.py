"""
Command line runs (`mage run`) recorded as pipeline runs, so run-diff, reproduce and the
runs page see them (I-103).

The run is recorded when it ends, with its final status: a pipeline run created while it
ran would be RUNNING, and the scheduler of a server on the same database would take it and
run its blocks again. The code and environment are hashed when the run starts
(run_records.prepare), so the record shows what it started with. Runs go under a trigger
of the pipeline named "Command line", which is inactive and starts nothing.
"""
import os
import socket
from datetime import date, datetime, timezone
from typing import Dict, List, Optional

TRIGGER_NAME = 'Command line'


def _trigger(pipeline):
    from mage_ai.orchestration.run_records import inactive_trigger

    return inactive_trigger(pipeline, TRIGGER_NAME, description='Runs started with mage run.')


def _stored_variables(variables: Optional[Dict]) -> Dict:
    """
    The run's variables as JSON: dates and times as ISO 8601 text, so the run's
    execution_date is kept and mage reproduce runs with the same one (I-1067).
    """
    import json

    def iso(value):
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        return str(value)

    return json.loads(json.dumps(dict(variables or {}), default=iso))


def record(
    pipeline,
    prepared: Optional[Dict],
    summary: List[Dict],
    variables: Dict,
    started_at: datetime,
    failed: bool,
    execution_partition: Optional[str] = None,
    stopped: bool = False,
):
    """
    Records a finished command line run: its pipeline run and block runs with their
    statuses, times and output digests, and its run record. Returns the pipeline run. A run
    stopped with Ctrl+C is CANCELLED, and so are its blocks that did not finish.
    """
    from mage_ai.orchestration import run_records
    from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
    from mage_ai.orchestration.fusion import executable

    trigger = _trigger(pipeline)
    completed_at = datetime.now(timezone.utc)
    pipeline_run = PipelineRun.create(
        create_block_runs=False,
        pipeline_schedule_id=trigger.id,
        pipeline_uuid=pipeline.uuid,
        # The execution_date the blocks had, so mage reproduce gives the same one.
        execution_date=(variables or {}).get('execution_date')
        if isinstance((variables or {}).get('execution_date'), datetime) else started_at,
        started_at=started_at,
        completed_at=completed_at,
        status=PipelineRun.PipelineRunStatus.CANCELLED if stopped
        else PipelineRun.PipelineRunStatus.FAILED if failed
        else PipelineRun.PipelineRunStatus.COMPLETED,
        variables=_stored_variables(variables),
        metrics=dict(
            command_line=dict(host=socket.gethostname(), pid=os.getpid()),
            execution_partition=execution_partition,
        ),
    )
    rows = {row['block']: row for row in summary}
    for block in pipeline.blocks_by_uuid.values():
        if not executable(block):
            continue
        row = rows.get(block.uuid)
        metrics = {}
        if row is not None and row.get('retries'):
            metrics['retries'] = row['retries']
        if row is None:
            status = BlockRun.BlockRunStatus.UPSTREAM_FAILED if failed and not stopped \
                else BlockRun.BlockRunStatus.CANCELLED
        elif row.get('status'):
            # Skipped, or not run after a failed upstream block.
            status = BlockRun.BlockRunStatus(row['status'])
        elif row.get('failed'):
            # A row is marked failed until its block ends: one that ran when the process was
            # stopped has no error.
            status = BlockRun.BlockRunStatus.CANCELLED if stopped and not row.get('error') \
                else BlockRun.BlockRunStatus.FAILED
            if row.get('error'):
                metrics['error'] = row['error']
        else:
            status = BlockRun.BlockRunStatus.COMPLETED
            try:
                metrics['outputs'] = run_records.output_digests(
                    pipeline, block.uuid, execution_partition,
                )
            except Exception as error:
                metrics['outputs_error'] = str(error)
        BlockRun.create(
            pipeline_run_id=pipeline_run.id,
            block_uuid=block.uuid,
            status=status,
            started_at=(row or {}).get('started_at'),
            completed_at=(row or {}).get('completed_at'),
            metrics=metrics or None,
        )
    if prepared is not None:
        run_records.write_manifest(pipeline, pipeline_run, prepared)
    return pipeline_run
