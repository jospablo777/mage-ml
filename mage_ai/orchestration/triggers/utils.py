from time import monotonic, sleep
from typing import Dict, List, Optional, Union

from mage_ai.data_preparation.models.block.remote.models import RemoteBlock
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleStatus
from mage_ai.orchestration.db import db_connection, safe_db_query
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.orchestration.pipeline_scheduler import configure_pipeline_run_payload
from mage_ai.orchestration.triggers.constants import DEFAULT_POLL_INTERVAL
from mage_ai.shared.hash import merge_dict


def check_pipeline_run_status(
    pipeline_run: PipelineRun,
    error_on_failure: bool = False,
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    poll_timeout: Optional[float] = None,
    verbose: bool = True,
) -> PipelineRun:
    if poll_interval < 0:
        raise ValueError('poll_interval must be nonnegative')
    if poll_timeout is not None and poll_timeout < 0:
        raise ValueError('poll_timeout must be nonnegative')
    pipeline_uuid = pipeline_run.pipeline_uuid

    poll_start = monotonic()
    while True:
        db_connection.session.refresh(pipeline_run)
        status = pipeline_run.status.value
        message = f'Pipeline run {pipeline_run.id} for pipeline {pipeline_uuid}: {status}.'

        if PipelineRun.PipelineRunStatus.FAILED.value == status:
            if error_on_failure:
                raise Exception(message)
            else:
                break

        if verbose:
            print(message)

        if status in [
            PipelineRun.PipelineRunStatus.CANCELLED.value,
            PipelineRun.PipelineRunStatus.COMPLETED.value,
        ]:
            break

        sleep_duration = poll_interval
        if poll_timeout is not None:
            elapsed = monotonic() - poll_start
            remaining = poll_timeout - elapsed
            if remaining <= 0:
                raise TimeoutError(
                    f'Pipeline run {pipeline_run.id} for pipeline {pipeline_uuid}: time out after '
                    f'{elapsed:.3f} seconds. Last status was {status}.'
                )
            sleep_duration = min(sleep_duration, remaining)
        sleep(sleep_duration)

    return pipeline_run


def create_and_cancel_pipeline_run(
    pipeline: Pipeline,
    pipeline_schedule: PipelineSchedule,
    payload: Dict,
    message: str = None,
    claim: bool = False,
) -> Optional[PipelineRun]:
    """
    A run created cancelled (a trigger skipping while its previous run is still running).
    With claim, the scheduler's occurrence is claimed with it, so a second scheduler skips
    it (I-950); None when another one claimed it first.
    """
    from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler

    payload_copy = payload.copy()
    configured_payload, _ = configure_pipeline_run_payload(
        pipeline_schedule,
        pipeline.type,
        payload_copy,
        pipeline=pipeline,
    )
    configured_payload['create_block_runs'] = False
    pipeline_run = PipelineRun.create(prevent_duplicates=claim, **configured_payload)
    if pipeline_run is None:
        return None
    update = dict(status=PipelineRun.PipelineRunStatus.CANCELLED)
    if message:
        pipeline_scheduler = PipelineScheduler(pipeline_run)
        pipeline_scheduler.logger.warning(message, **pipeline_scheduler.build_tags())
        # On the run too: it showed as cancelled like a run someone stopped, and only its
        # log said why.
        update['metrics'] = merge_dict(pipeline_run.metrics or {}, dict(cancelled_reason=message))
    pipeline_run.update(**update)
    return pipeline_run


@safe_db_query
def create_and_start_pipeline_run(
    pipeline: Pipeline,
    pipeline_schedule: PipelineSchedule,
    payload: Dict = None,
    should_schedule: bool = False,
    remote_blocks: List[Union[Dict, RemoteBlock]] = None,
) -> PipelineRun:
    if payload is None:
        payload = {}

    configured_payload, is_integration = configure_pipeline_run_payload(
        pipeline_schedule,
        pipeline.type,
        payload,
        pipeline=pipeline,
    )

    if remote_blocks:
        variables = configured_payload.get('variables', {})
        if variables.get('remote_blocks'):
            remote_blocks = variables.get('remote_blocks', []) + remote_blocks
        variables['remote_blocks'] = remote_blocks
        configured_payload['variables'] = variables

    pipeline_run = PipelineRun.create(**configured_payload)

    # Do not start the pipeline run immediately due to concurrency control
    if should_schedule:
        from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler

        pipeline_scheduler = PipelineScheduler(pipeline_run)

        # if is_integration:
        #     initialize_state_and_runs(
        #         pipeline_run,
        #         pipeline_scheduler.logger,
        #         pipeline_run.get_variables(),
        #     )

        try:
            pipeline_scheduler.start(should_schedule=should_schedule)
        except AssertionError as err:
            if 'can only test a child process' in str(err):
                print(
                    '[WARNING] triggers.utils.create_and_start_pipeline_run '
                    f'({pipeline.uuid} {pipeline_schedule.id}): '
                    f'{err}'
                )
            else:
                raise err

    if ScheduleStatus.ACTIVE != pipeline_schedule.status:
        pipeline_schedule.update(status=ScheduleStatus.ACTIVE)

    return pipeline_run
