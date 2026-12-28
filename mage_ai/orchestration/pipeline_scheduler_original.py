import collections
import os
import shutil
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, Generator, List, Optional, Set, Tuple

import pytz
from dateutil.relativedelta import relativedelta
from sqlalchemy import desc, func, update

from mage_ai.data_integrations.utils.scheduler import (
    clear_source_output_files,
    get_extra_variables,
    initialize_state_and_runs,
)
from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
from mage_ai.data_preparation.logging.logger import DictLogger
from mage_ai.data_preparation.logging.logger_manager_factory import LoggerManagerFactory
from mage_ai.data_preparation.models.constants import (
    PIPELINES_FOLDER,
    ExecutorType,
    PipelineType,
)
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import (
    ScheduleInterval,
    ScheduleStatus,
    ScheduleType,
    TriggerError,
    check_trigger,
    get_triggers_by_pipeline_with_cache,
    get_triggers_file_path,
    trigger_file_error,
    trigger_file_problems,
    triggers_cache,
)
from mage_ai.data_preparation.repo_manager import get_repo_config
from mage_ai.data_preparation.shared.retry import resolve_retry_config
from mage_ai.data_preparation.sync.git_sync import get_sync_config
from mage_ai.orchestration import attempt_fence
from mage_ai.orchestration.after_runs import start_followers
from mage_ai.orchestration.concurrency import ConcurrencyConfig, OnLimitReached
from mage_ai.orchestration.db import (
    db_connection,
    keeps_loaded_state,
    safe_db_query,
)
from mage_ai.orchestration.db.models.schedules import (
    Backfill,
    BlockRun,
    EventMatcher,
    GenericJob,
    PipelineRun,
    PipelineSchedule,
)
from mage_ai.orchestration.db.patience import (
    clear_outage_note,
    outage_note,
    patient,
    unreachable,
)
from mage_ai.orchestration.fusion import (
    fusion_enabled,
    stage_block_runs,
    verification_mode,
)
from mage_ai.orchestration.job_manager import JobType, get_job_manager
from mage_ai.orchestration.metrics.pipeline_run import (
    calculate_destination_metrics,
    calculate_pipeline_run_metrics,
    calculate_source_metrics,
)
from mage_ai.orchestration.notification.config import NotificationConfig
from mage_ai.orchestration.notification.sender import NotificationSender
from mage_ai.orchestration.pipeline_callbacks import run_pipeline_callbacks
from mage_ai.orchestration.trigger_rules import continues_after_failure
from mage_ai.orchestration.utils.distributed_lock import DistributedLock
from mage_ai.orchestration.utils.git import log_git_sync, run_git_sync
from mage_ai.orchestration.utils.resources import get_compute, get_memory
from mage_ai.server.logger import Logger
from mage_ai.settings import HOSTNAME
from mage_ai.settings.platform import (
    project_platform_activated,
    repo_path_from_database_query_to_project_repo_path,
)
from mage_ai.settings.platform.utils import get_pipeline_from_platform
from mage_ai.settings.repo import get_repo_path, in_project_folder
from mage_ai.settings.server import RESTART_STREAMING_PIPELINES_ON_REQUIREMENTS_CHANGE
from mage_ai.shared.array import find
from mage_ai.shared.dates import as_utc, compare, utc_now
from mage_ai.shared.environments import get_env
from mage_ai.shared.hash import index_by, merge_dict
from mage_ai.shared.retry import retry

MEMORY_USAGE_MAXIMUM = 0.95

lock = DistributedLock()
logger = Logger().new_server_logger(__name__)

# The job manager starts a multiprocessing Manager process, so it is created on first
# use. Created on import, it failed every process started with spawn that imported
# this module, such as the notebook's pipeline runs on macOS.



# Free space under which a disk counts as full: a block's process could not start or write
# its logs and outputs (L-216).
DISK_FULL_BYTES = 64 * 2**20


def _full_disk(path: str) -> Optional[str]:
    """The path, when the disk that holds it has less than DISK_FULL_BYTES free."""
    try:
        return path if shutil.disk_usage(path).free < DISK_FULL_BYTES else None
    except OSError:
        return None


def _crash_cause(metrics: Dict) -> str:
    """Why a block's process died, when the control group's counter of out-of-memory kills
    says: the kernel kills such a process without a word in its log. Or when the disk that
    holds the project's data was full as it died: the process could not start or write, and
    its logs are empty (L-216)."""
    from mage_ai.shared import cgroups

    if metrics.get('disk_full'):
        return (f'When it died, the disk that holds {metrics["disk_full"]} was full: a block '
                'cannot start or write its logs and outputs without space. Free space there '
                'and run it again.')
    before, now = metrics.get('oom_kills'), cgroups.oom_kills()
    if before is None or now is None or now <= before:
        return ('It may run out of memory or crash in native code; its logs show how far it '
                'got.')
    limit = cgroups.memory_limit()
    where = f' (the limit here is {limit / 2**30:.1f} GiB)' if limit else ''
    return (f'The last time, the system stopped it for using more memory than it could have'
            f'{where}. Give the block less data at once or more memory.')

class PipelineScheduler:
    def __init__(
        self,
        pipeline_run: PipelineRun,
    ) -> None:
        self.pipeline_run = pipeline_run
        self.pipeline_schedule = pipeline_run.pipeline_schedule
        # The attempt each block run this worker claimed has; its status writes apply
        # only while that attempt is the block run's (BlockRun.update_if_attempt).
        self.attempts: Dict[int, int] = {}
        self.pipeline = get_pipeline_from_platform(
            pipeline_run.pipeline_uuid,
            repo_path=self.pipeline_schedule.repo_path if self.pipeline_schedule else None,
        )
        # Get the list of integration stream if the pipeline is data integration pipeline
        self.streams = []
        if self.pipeline.type == PipelineType.INTEGRATION:
            try:
                self.streams = self.pipeline.streams(
                    self.pipeline_run.get_variables(
                        extra_variables=get_extra_variables(self.pipeline)
                    )
                )
            except Exception:
                logger.exception(f'Fail to get streams for {pipeline_run}')
                traceback.print_exc()

        # Initialize the logger
        self.logger_manager = LoggerManagerFactory.get_logger_manager(
            pipeline_uuid=self.pipeline.uuid,
            filename='scheduler.log',
            partition=self.pipeline_run.execution_partition,
            repo_config=self.pipeline.repo_config,
        )
        self.logger = DictLogger(self.logger_manager.logger)

        # Initialize the notification sender
        self.notification_sender = NotificationSender(
            NotificationConfig.load(
                config=merge_dict(
                    self.pipeline.repo_config.notification_config,
                    self.pipeline.notification_config,
                )
            )
        )

        # A running run goes on under the default limits when the pipeline's cannot be
        # read; the scheduler pass starts no new run of it and logs why (L-268).
        self.concurrency_config = load_concurrency_config(self.pipeline) or ConcurrencyConfig()

        # Other pipeline scheduling settings. An all_done block runs after a failed block,
        # so a run of its pipeline goes on after a failure and fails when it ends.
        settings = None
        if self.pipeline_schedule:
            try:
                settings = self.pipeline_schedule.get_settings()
            except (TypeError, ValueError) as error:
                # Settings saved before they were checked: the run raised here on every
                # pass, never advanced and stayed running (L-269). It goes on with the
                # defaults (blocks may not fail).
                logger.error(f'Pipeline run {pipeline_run.id}: {error} The run goes on with '
                             'the default settings.')
        self.allow_blocks_to_fail = (
            settings.allow_blocks_to_fail if settings else False
        ) or continues_after_failure(self.pipeline)

    @safe_db_query
    @keeps_loaded_state
    def start(self, should_schedule: bool = True) -> bool:
        """Start the pipeline run.

        This method starts the pipeline run by performing necessary actions
        * Update the pipeline run status
        * Optionally scheduling the pipeline execution

        Args:
            should_schedule (bool, optional): Flag indicating whether to schedule
                the pipeline execution. Defaults to True.

        Returns:
            bool: Whether the pipeline run is started successfully
        """
        if self.pipeline_run.status == PipelineRun.PipelineRunStatus.RUNNING:
            return True

        lock_key = f'pipeline_run_{self.pipeline_run.id}'
        if not lock.try_acquire_lock(lock_key):
            return

        tags = self.build_tags()

        is_integration = PipelineType.INTEGRATION == self.pipeline.type

        kind, problem = 'variables_error', self.__check_variables()
        if not problem:
            kind, problem = 'workers_error', self.__check_workers()
        if problem:
            lock.release_lock(lock_key)
            self.logger.error(problem, **tags)
            self.pipeline_run.update(
                status=PipelineRun.PipelineRunStatus.FAILED,
                metrics=merge_dict(self.pipeline_run.metrics or {}, {kind: problem}),
            )
            self.notification_sender.send_pipeline_run_failure_message(
                pipeline=self.pipeline,
                pipeline_run=self.pipeline_run,
                error=problem,
            )
            return False

        try:
            block_runs = BlockRun.query.filter(
                BlockRun.pipeline_run_id == self.pipeline_run.id
            ).all()

            if len(block_runs) == 0:
                if is_integration:
                    clear_source_output_files(
                        self.pipeline_run,
                        self.pipeline,
                        self.logger,
                    )
                    initialize_state_and_runs(
                        self.pipeline_run,
                        self.pipeline,
                        self.logger,
                        self.pipeline_run.get_variables(),
                    )
                else:
                    self.pipeline_run.create_block_runs()
        except Exception as e:
            error_msg = 'Fail to initialize block runs.'
            self.logger.exception(
                error_msg,
                **merge_dict(
                    tags,
                    dict(
                        error=e,
                    ),
                ),
            )
            self.pipeline_run.update(status=PipelineRun.PipelineRunStatus.FAILED)
            self.notification_sender.send_pipeline_run_failure_message(
                pipeline=self.pipeline,
                pipeline_run=self.pipeline_run,
                error=error_msg,
            )
            return False
        finally:
            lock.release_lock(lock_key)

        self.pipeline_run.update(
            started_at=datetime.now(tz=pytz.UTC),
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.__record_run()
        self.__prepare_worker_merges()
        if should_schedule:
            self.schedule()
        return True

    def __prepare_worker_merges(self) -> None:
        """
        Checks, in the background of this long-lived process, whether the pipeline's Python
        workers can run as one environment, and builds it (environments/merges.py); runs use
        it once ready. Never blocks or fails the run.
        """
        try:
            from mage_ai.data_preparation.environments import merges

            merges.refresh(self.pipeline)
        except Exception as error:
            self.logger.warning(
                f'Checking whether the Python workers can run as one failed: {error}',
                **self.build_tags(),
            )

    def __check_workers(self) -> Optional[str]:
        """What is wrong with the Python workers of the run's blocks, before the first (F-43)."""
        from mage_ai.data_preparation import environments

        try:
            unprepared, problems = environments.check_workers(self.pipeline)
        except Exception as error:
            # Each block looks for its worker when it starts, and says what is wrong.
            self.logger.warning(f'The Python workers were not checked: {error}',
                                **self.build_tags())
            return None
        problems += [environments.not_prepared(worker.alias) for worker in unprepared]
        return f'The run was not started: {" ".join(problems)}' if problems else None

    def __check_variables(self) -> Optional[str]:
        """
        The run's variables against the pipeline's declared types (run_variables.py), for
        runs no API checked (schedules, backfills): the problem, or None; typed values the
        run set are stored typed.
        """
        from mage_ai.orchestration.run_variables import RunVariableError, check_run

        try:
            schedule = self.pipeline_run.pipeline_schedule
            typed = check_run(
                self.pipeline,
                schedule.variables if schedule else None,
                self.pipeline_run.variables,
            )
        except RunVariableError as error:
            return f'The run was not started: {error}'
        except Exception as error:
            return f'The run was not started: its variable types are wrong: {error}'
        if typed != (self.pipeline_run.variables or {}):
            self.pipeline_run.update(variables=typed)
        return None

    def __record_run(self) -> None:
        """The run's manifest: its code, environment and variables (run_records.py)."""
        from mage_ai.orchestration import fusion, run_records

        if not run_records.enabled() or fusion.verification_mode(self.pipeline_run):
            return
        try:
            run_records.capture(self.pipeline, self.pipeline_run)
        except Exception as error:
            self.logger.warning(
                f'Recording the run record of pipeline run {self.pipeline_run.id} failed: '
                f'{error}',
                **self.build_tags(),
            )

    @safe_db_query
    def stop(self) -> None:
        stop_pipeline_run(
            self.pipeline_run,
            self.pipeline,
        )

    @safe_db_query
    @keeps_loaded_state
    def schedule(self, block_runs: List[BlockRun] = None) -> None:
        # Held for the tick and released after it, renewed while the tick runs: it used to
        # expire after 10 seconds without a release, which skipped every tick in between,
        # and a tick longer than its expiry let another replica in. The expiry only frees
        # the lock of a process that died holding it.
        key = f'pipeline_run_{self.pipeline_run.id}'
        with lock.held(key, timeout=SCHEDULE_LOCK_SECONDS) as acquired:
            if acquired:
                self.__schedule(block_runs)

    def __refresh_block_runs(self) -> None:
        """
        The run's block runs as the database has them now, in one query. Each was read again
        on its own, twice a pass: 2,000 queries a pass with 200 runs of 5 blocks in progress.
        """
        # One query: the relationship's load and then a second read of the same rows were
        # two (workers change the block runs, so they are read fresh each tick).
        from sqlalchemy.orm.attributes import set_committed_value

        block_runs = BlockRun.query.filter(
            BlockRun.pipeline_run_id == self.pipeline_run.id,
        ).order_by(BlockRun.id).populate_existing().all()
        set_committed_value(self.pipeline_run, 'block_runs', block_runs)

    def __schedule(self, block_runs: List[BlockRun] = None) -> None:
        self.__run_heartbeat()

        self.__refresh_block_runs()

        if PipelineType.STREAMING == self.pipeline.type:
            self.__schedule_pipeline()
        else:
            schedule = PipelineSchedule.get(
                self.pipeline_run.pipeline_schedule_id,
            )
            backfills = schedule.backfills if schedule else []
            backfill = backfills[0] if len(backfills) >= 1 else None

            if (
                backfill is not None
                and backfill.status == Backfill.Status.INITIAL
                and self.pipeline_run.status == PipelineRun.PipelineRunStatus.RUNNING
            ):
                backfill.update(
                    status=Backfill.Status.RUNNING,
                )

            if self.pipeline_run.all_blocks_completed(self.allow_blocks_to_fail):
                if PipelineType.INTEGRATION == self.pipeline.type:
                    tags = self.build_tags()
                    calculate_pipeline_run_metrics(
                        self.pipeline_run,
                        self.pipeline,
                        logger=self.logger,
                        logging_tags=tags,
                    )

                if self.pipeline_run.any_blocks_failed():
                    self.pipeline_run.update(
                        status=PipelineRun.PipelineRunStatus.FAILED,
                        completed_at=datetime.now(tz=pytz.UTC),
                    )
                    failed_block_runs = self.pipeline_run.failed_block_runs
                    error_msg = (
                        'Failed blocks: '
                        f'{", ".join([b.block_uuid for b in failed_block_runs])}.'
                    )
                    self.on_pipeline_run_failure(error_msg)
                else:
                    self.pipeline_run.complete()
                    self.notification_sender.send_pipeline_run_success_message(
                        pipeline=self.pipeline,
                        pipeline_run=self.pipeline_run,
                    )
                    run_pipeline_callbacks(
                        self.pipeline, self.pipeline_run, 'success',
                        logger=self.logger, logging_tags=self.build_tags(),
                    )
                    start_followers(self.pipeline_run, 'completed')
                    _render_reports_after(self.pipeline_run)
                    _clean_after_success(self.pipeline, self.pipeline_run)

                self.logger_manager.output_logs_to_destination()

                if schedule:
                    if backfill is not None:
                        """
                        Exclude old pipeline run retries associated with the backfill
                        (if a backfill's runs had failed and the backfill was retried, those
                        previous runs are no longer relevant) and check if the backfill's
                        latest pipeline runs with different execution dates were successfull.
                        """
                        latest_pipeline_runs = (
                            PipelineSchedule.fetch_latest_pipeline_runs_without_retries([
                                backfill.pipeline_schedule_id
                            ])
                        )
                        if all([
                            PipelineRun.PipelineRunStatus.COMPLETED == pr.status
                            for pr in latest_pipeline_runs
                        ]):
                            backfill.update(
                                completed_at=datetime.now(tz=pytz.UTC),
                                status=Backfill.Status.COMPLETED,
                            )
                            schedule.update(
                                status=ScheduleStatus.INACTIVE,
                            )
                    # If running once, update the schedule to inactive when pipeline run is done
                    elif (
                        schedule.status == ScheduleStatus.ACTIVE
                        and schedule.schedule_type == ScheduleType.TIME
                        and schedule.schedule_interval == ScheduleInterval.ONCE
                    ):
                        schedule.update(status=ScheduleStatus.INACTIVE)
            elif self.__check_pipeline_run_timeout():
                status = (
                    self.pipeline_schedule.timeout_status or PipelineRun.PipelineRunStatus.FAILED
                )
                self.pipeline_run.update(status=status)
                self.on_pipeline_run_failure('Pipeline run timed out.', status=status)
            elif self.pipeline_run.any_blocks_failed() and not self.allow_blocks_to_fail:
                self.pipeline_run.update(status=PipelineRun.PipelineRunStatus.FAILED)

                # Backfill status updated to "failed" if at least 1 of its pipeline runs failed
                if backfill is not None:
                    latest_pipeline_runs = (
                        PipelineSchedule.fetch_latest_pipeline_runs_without_retries([
                            backfill.pipeline_schedule_id
                        ])
                    )
                    if any([
                        PipelineRun.PipelineRunStatus.FAILED == pr.status
                        for pr in latest_pipeline_runs
                    ]):
                        backfill.update(
                            status=Backfill.Status.FAILED,
                        )

                failed_block_runs = self.pipeline_run.failed_block_runs
                error_msg = (
                    'Failed blocks: ' f'{", ".join([b.block_uuid for b in failed_block_runs])}.'
                )

                self.on_pipeline_run_failure(error_msg)
            elif PipelineType.INTEGRATION == self.pipeline.type:
                # Integration streams ignored block timeouts (upstream #5133).
                if not self.__check_block_run_timeout():
                    self.__schedule_integration_streams(block_runs)
            elif self.pipeline.run_pipeline_in_one_process:
                # Block timeouts were checked only for block-by-block runs (upstream #5133).
                if not self.__check_block_run_timeout(kill_pipeline_run=True):
                    self.__schedule_pipeline()
            else:
                if not self.__check_block_run_timeout():
                    self.__schedule_blocks(block_runs)

    @safe_db_query
    def on_pipeline_run_failure(
        self,
        error_msg: str,
        status=PipelineRun.PipelineRunStatus.FAILED,
    ) -> None:

        if status == PipelineRun.PipelineRunStatus.FAILED:
            # Only send notification when pipeline run status is FAILED
            failed_block_runs = self.pipeline_run.failed_block_runs
            stacktrace = None
            for br in failed_block_runs:
                if br.metrics:
                    message = br.metrics.get('error', {}).get('message')
                    if message:
                        message_split = message.split('\n')
                        # Truncate the error message if it has too many lines, set max
                        # lines at 50
                        if len(message_split) > 50:
                            message_split = message_split[-50:]
                            message_split.insert(0, '... (error truncated)')
                        message = '\n'.join(message_split)
                        stacktrace = f'Error for block {br.block_uuid}:\n{message}'
                        break

            self.notification_sender.send_pipeline_run_failure_message(
                pipeline=self.pipeline,
                pipeline_run=self.pipeline_run,
                error=error_msg,
                stacktrace=stacktrace,
            )
            run_pipeline_callbacks(
                self.pipeline, self.pipeline_run, 'failure', error=error_msg,
                logger=self.logger, logging_tags=self.build_tags(),
            )

        # Cancel block runs that are still in progress for the pipeline run.
        cancel_block_runs_and_jobs(self.pipeline_run, self.pipeline)

        if status == PipelineRun.PipelineRunStatus.FAILED:
            start_followers(self.pipeline_run, 'failed')

    def __update_claimed(self, block_run: BlockRun, **values) -> bool:
        """
        Writes a status this worker reached. A block run claimed by this worker is updated
        only while its attempt is still this worker's: after a reset, a timeout, a cancel
        or a claim by another worker, the late result is discarded.
        """
        attempt = self.attempts.get(block_run.id)
        if attempt is None:
            block_run.update(**values)
            return True
        if BlockRun.update_if_attempt(block_run.id, attempt, **values):
            return True
        block_run.refresh()
        if block_run.attempt == attempt and block_run.status == values.get('status'):
            # A try whose write landed before the connection dropped (L-278).
            return True
        self.logger.warning(
            f'BlockRun {block_run.id} (block_uuid: {block_run.block_uuid}) attempt {attempt} '
            f'was superseded (now {block_run.status}, attempt {block_run.attempt}); its '
            f'result {values.get("status")} is discarded.',
            **self.build_tags(block_run_id=block_run.id, block_uuid=block_run.block_uuid),
        )
        return False

    def __record_completion(self, block_run: BlockRun, metrics: Dict = None) -> bool:
        @retry(retries=2, delay=5)
        def update_status(metrics=metrics) -> bool:
            metrics_prev = block_run.metrics or {}
            if metrics:
                metrics_prev.update(metrics)
            return self.__update_claimed(
                block_run,
                status=BlockRun.BlockRunStatus.COMPLETED,
                completed_at=datetime.now(tz=pytz.UTC),
                metrics=metrics_prev,
            )

        return update_status()

    @patient('Recording the completion')
    def on_block_complete(
        self,
        block_uuid: str,
        metrics: Dict = None,
    ) -> None:
        block_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id, block_uuid=block_uuid)
        if not self.__record_completion(block_run, metrics):
            return

        self.logger.info(
            f'BlockRun {block_run.id} (block_uuid: {block_uuid}) completes.',
            **self.build_tags(
                block_run_id=block_run.id,
                block_uuid=block_run.block_uuid,
            ),
        )

        self.pipeline_run.refresh()
        if self.pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
            return
        else:
            self.schedule()

    @patient('Recording the completion')
    def on_block_complete_without_schedule(
        self,
        block_uuid: str,
        metrics: Dict = None,
    ) -> None:
        block_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id, block_uuid=block_uuid)
        if not self.__record_completion(block_run, metrics):
            return

        self.logger.info(
            f'BlockRun {block_run.id} (block_uuid: {block_uuid}) completes.',
            **self.build_tags(
                block_run_id=block_run.id,
                block_uuid=block_run.block_uuid,
            ),
        )

    @patient('Recording the failure')
    def on_block_failure(self, block_uuid: str, **kwargs) -> None:
        job_manager = get_job_manager()
        block_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id, block_uuid=block_uuid)
        metrics = block_run.metrics or {}

        @retry(retries=2, delay=5)
        def update_status() -> bool:
            return self.__update_claimed(
                block_run,
                metrics=metrics,
                status=BlockRun.BlockRunStatus.FAILED,
            )

        error = kwargs.get('error', {})
        if error:
            metrics['error'] = dict(
                error=str(error.get('error')),
                errors=error.get('errors'),
                message=error.get('message'),
            )

        if not update_status():
            return

        tags = self.build_tags(
            block_run_id=block_run.id, block_uuid=block_run.block_uuid, error=error.get('error')
        )

        self.logger.exception(
            f'BlockRun {block_run.id} (block_uuid: {block_uuid}) failed.',
            **tags,
        )

        if not self.allow_blocks_to_fail:
            if PipelineType.INTEGRATION == self.pipeline.type:
                # If a block/stream fails, stop all other streams
                job_manager.kill_pipeline_run_job(self.pipeline_run.id)
                for stream in self.streams:
                    job_manager.kill_integration_stream_job(
                        self.pipeline_run.id, stream.get('tap_stream_id')
                    )

                calculate_pipeline_run_metrics(
                    self.pipeline_run,
                    self.pipeline,
                    logger=self.logger,
                    logging_tags=tags,
                )

    def memory_usage_failure(self, tags: Dict = None) -> None:
        if tags is None:
            tags = dict()
        msg = (
            'Memory usage across all pipeline runs has reached or exceeded the maximum '
            f'limit of {int(MEMORY_USAGE_MAXIMUM * 100)}%.'
        )
        self.logger.info(msg, **tags)

        self.stop()

        self.notification_sender.send_pipeline_run_failure_message(
            pipeline=self.pipeline,
            pipeline_run=self.pipeline_run,
            summary=msg,
        )

        if PipelineType.INTEGRATION == self.pipeline.type:
            calculate_pipeline_run_metrics(
                self.pipeline_run,
                self.pipeline,
                logger=self.logger,
                logging_tags=tags,
            )

    def build_tags(self, block_run=None, **kwargs):
        base_tags = dict(
            pipeline_run_id=self.pipeline_run.id,
            pipeline_schedule_id=self.pipeline_run.pipeline_schedule_id,
            pipeline_uuid=self.pipeline.uuid,
        )
        if block_run is not None:
            base_tags['block_run_id'] = block_run.id
            base_tags['block_uuid'] = block_run.block_uuid
        if HOSTNAME:
            base_tags['hostname'] = HOSTNAME
        return merge_dict(kwargs, base_tags)

    @safe_db_query
    def __check_pipeline_run_timeout(self) -> bool:
        """
        Check run timeout for pipeline run. The method checks if a pipeline run timeout is set
        and compares to the pipeline run time. If the run time is greater than the timeout,
        the run will be put into a failed state and the corresponding job is cancelled.

        Returns:
            bool: True if the pipeline run has timed out, False otherwise.
        """
        try:
            pipeline_run_timeout = self.pipeline_schedule.timeout

            if self.pipeline_run.started_at and pipeline_run_timeout:
                time_difference = (
                    datetime.now(tz=pytz.UTC).timestamp()
                    - as_utc(self.pipeline_run.started_at).timestamp()
                )
                if time_difference > int(pipeline_run_timeout):
                    self.logger.error(
                        f'Pipeline run timed out after {int(time_difference)} seconds',
                        **self.build_tags(),
                    )
                    return True
        except Exception as error:
            # Swallowed, a timeout the scheduler could not read never ended the run (L-257).
            self.logger.error(
                f'The run timeout is not checked: {error}',
                **self.build_tags(),
            )

        return False

    @safe_db_query
    def __check_block_run_timeout(self, kill_pipeline_run: bool = False) -> bool:
        """
        Check run timeout block runs. This method checks if a block run has exceeded its
        timeout and puts the block run into a failed state and cancels its job: the block
        run's, or with kill_pipeline_run the pipeline run's, which runs every block of a
        pipeline that runs in one process.

        Returns:
            bool: True if any block runs have timed out, False otherwise.
        """
        block_runs = self.pipeline_run.running_block_runs

        any_block_run_timed_out = False
        for block_run in block_runs:
            try:
                block = self.pipeline.get_block(block_run.block_uuid)
                if block and block.timeout and block_run.started_at:
                    time_difference = (
                        datetime.now(tz=pytz.UTC).timestamp()
                        - as_utc(block_run.started_at).timestamp()
                    )
                    if time_difference > int(block.timeout):
                        # Get logger from block_executor so that the error log shows up in the
                        # block run log file and not the pipeline run log file.
                        block_executor = ExecutorFactory.get_block_executor(
                            self.pipeline,
                            block.uuid,
                            execution_partition=self.pipeline_run.execution_partition,
                        )
                        block_executor.logger.error(
                            f'Block {block_run.block_uuid} timed out after '
                            + f'{int(time_difference)} seconds',
                            **block_executor.build_tags(
                                block_run_id=block_run.id,
                                pipeline_run_id=self.pipeline_run.id,
                            ),
                        )
                        self.on_block_failure(block_run.block_uuid)
                        job_manager = get_job_manager()
                        if PipelineType.INTEGRATION == self.pipeline.type:
                            self.__kill_integration_stream_of(block_run)
                        elif kill_pipeline_run:
                            job_manager.kill_pipeline_run_job(self.pipeline_run.id)
                        else:
                            job_manager.kill_block_run_job(block_run.id)
                        any_block_run_timed_out = True
            except Exception:
                pass
        return any_block_run_timed_out

    def __kill_integration_stream_of(self, block_run: BlockRun) -> None:
        """
        Stop the job that runs a block run's stream: its own job when the stream runs in
        parallel, the pipeline run's job that runs the other streams in turn otherwise.
        Integration block run UUIDs are [block UUID]:[stream]:[index].
        """
        parts = block_run.block_uuid.split(':')
        tap_stream_id = parts[-2] if len(parts) >= 3 else None
        stream = find(lambda s: s.get('tap_stream_id') == tap_stream_id, self.streams or [])
        job_manager = get_job_manager()
        if stream and stream.get('run_in_parallel'):
            job_manager.kill_integration_stream_job(self.pipeline_run.id, tap_stream_id)
        else:
            job_manager.kill_pipeline_run_job(self.pipeline_run.id)

    def __schedule_blocks(self, block_runs: List[BlockRun] = None) -> None:
        """Schedule the block runs for execution.

        This method schedules the block runs for execution by adding jobs to the job manager.
        It updates the statuses of the initial block runs and fetches any crashed block runs.
        The block runs to be scheduled are determined based on the provided block runs or the
        executable block runs of the pipeline run. The method adds jobs to the job manager for
        each block run, invoking the `run_block` function with the pipeline run ID, block run ID,
        variables, and tags as arguments.

        Args:
            block_runs (List[BlockRun], optional): A list of block runs. Defaults to None.

        Returns:
            None
        """
        self.pipeline_run.update_block_run_statuses(self.pipeline_run.initial_block_runs)
        if block_runs is None:
            block_runs_to_schedule = self.pipeline_run.executable_block_runs(
                allow_blocks_to_fail=self.allow_blocks_to_fail,
            )
        else:
            block_runs_to_schedule = block_runs
        block_runs_to_schedule = self.__fetch_crashed_block_runs() + block_runs_to_schedule

        block_run_quota = len(block_runs_to_schedule)
        if self.concurrency_config.block_run_limit is not None:
            queued_or_running_block_runs = self.pipeline_run.queued_or_running_block_runs
            block_run_quota = self.concurrency_config.block_run_limit - len(
                queued_or_running_block_runs
            )
            if block_run_quota <= 0:
                return

        fused = fusion_enabled(self.pipeline, self.pipeline_run)
        for b in block_runs_to_schedule[:block_run_quota]:
            tags = dict(
                block_run_id=b.id,
                block_uuid=b.block_uuid,
            )

            job_manager = get_job_manager()
            # Which scheduler process runs the job: a job lost when that process stopped
            # is an interruption, not a crash of the block.
            launcher = _launcher(job_manager)
            if not self.__queue(b, launcher):
                continue
            stage = stage_block_runs(
                self.pipeline, b, self.pipeline_run.block_runs,
            ) if fused else [b]
            if len(stage) > 1:
                # One job runs the chain; its other block runs stay INITIAL until the
                # stage claims them, so this scheduler never starts them on their own.
                job_manager.add_job(
                    JobType.BLOCK_RUN,
                    b.id,
                    run_stage,
                    # args
                    self.pipeline_run.id,
                    [br.id for br in stage],
                    self.pipeline_run.get_variables(),
                    self.build_tags(**tags),
                )
                continue
            job_manager.add_job(
                JobType.BLOCK_RUN,
                b.id,
                run_block,
                # args
                self.pipeline_run.id,
                b.id,
                self.pipeline_run.get_variables(),
                self.build_tags(**tags),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                [
                    dict(
                        block_uuid=br.block_uuid,
                        id=br.id,
                        metrics=br.metrics,
                        status=br.status,
                    )
                    for br in self.pipeline_run.block_runs
                ],
                True,
            )

    def __queue(self, block_run: BlockRun, launcher: Optional[str]) -> bool:
        """
        Marks the block run QUEUED with what it holds, if the resources its block declares
        are free (resources.py); otherwise records why it waits, or fails it when its
        request can never fit. Returns whether it was queued.
        """
        from mage_ai.orchestration import resources

        metrics = dict(block_run.metrics or {})
        if launcher:
            metrics['launched_by'] = launcher
        from mage_ai.shared import cgroups

        oom_kills = cgroups.oom_kills()
        if oom_kills is not None:
            metrics['oom_kills'] = oom_kills
        block = self.pipeline.get_block(block_run.block_uuid)
        try:
            request = resources.request_of(block) if block else resources.Request()
            if request.empty and block is not None:
                # What it used in its last runs, when it declares nothing.
                policy = resources.policy_of(_project_metadata(self.pipeline.repo_path))
                if policy.learn_memory:
                    request = resources.learned_request(
                        _recent_memory_peaks(self.pipeline.uuid, block_run.block_uuid),
                    )
        except resources.ResourceError as error:
            self.__fail_admission(block_run, metrics, str(error))
            return False
        if request.empty:
            metrics.pop('waiting', None)
            return self.__mark_queued(block_run, metrics)

        # Admission reads what the active block runs hold and adds this one; schedulers
        # of other pipeline runs (and replicas, with Redis) do it one at a time.
        key = 'mage_resource_admission'
        if not lock.try_acquire_lock(key, timeout=SCHEDULE_LOCK_SECONDS):
            return False
        try:
            try:
                policy = resources.policy_of(_project_metadata(self.pipeline.repo_path))
            except resources.ResourceError as error:
                self.__fail_admission(block_run, metrics, str(error))
                return False
            active = BlockRun.query.filter(BlockRun.status.in_([
                BlockRun.BlockRunStatus.QUEUED,
                BlockRun.BlockRunStatus.RUNNING,
            ])).all()
            decision = resources.decide(
                request,
                policy,
                resources.held_by(active),
                os.path.basename(os.path.realpath(self.pipeline.repo_path)),
                launcher,
            )
            if decision.impossible:
                self.__fail_admission(
                    block_run, metrics, f'The block cannot start: {decision.reason}.',
                )
                return False
            if not decision.admitted:
                if (block_run.metrics or {}).get('waiting') != decision.reason:
                    block_run.update(metrics=dict(
                        block_run.metrics or {}, waiting=decision.reason,
                    ))
                return False
            metrics.pop('waiting', None)
            metrics['resources'] = decision.held
            return self.__mark_queued(block_run, metrics)
        finally:
            lock.release_lock(key)

    def __mark_queued(self, block_run: BlockRun, metrics: Dict) -> bool:
        """
        Marks the block run QUEUED only while it is still INITIAL. A stage claims the next
        block run of its chain between this scheduler's read and this write; the update
        used to take the block run back from the stage, which then discarded the block's
        result after the block had run, and the block ran a second time.
        """
        return self.__update_while(
            block_run,
            BlockRun.BlockRunStatus.INITIAL,
            metrics=metrics,
            queued_at=datetime.now(tz=pytz.UTC),
            status=BlockRun.BlockRunStatus.QUEUED,
        )

    def __update_while(self, block_run: BlockRun, expected, **values) -> bool:
        """Updates the block run only while its status is still expected, in one statement."""
        session = db_connection.session
        try:
            result = session.execute(
                update(BlockRun)
                .where(BlockRun.id == block_run.id, BlockRun.status == expected)
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            session.commit()
        except Exception:
            session.rollback()
            raise
        if result.rowcount == 1:
            # The row has what was written: set on the object, a reload saved. Not updated
            # means another process changed it: read it again.
            from sqlalchemy.orm.attributes import set_committed_value

            for key, value in values.items():
                set_committed_value(block_run, key, value)
            return True
        session.expire(block_run)
        return False

    def __fail_admission(self, block_run: BlockRun, metrics: Dict, message: str) -> None:
        metrics = dict(metrics)
        metrics.pop('waiting', None)
        metrics['error'] = dict(error=message, message=message)
        block_run.update(
            completed_at=datetime.now(tz=pytz.UTC),
            metrics=metrics,
            status=BlockRun.BlockRunStatus.FAILED,
        )
        self.logger.error(
            f'BlockRun {block_run.id} (block_uuid: {block_run.block_uuid}) failed: {message}',
            **self.build_tags(block_run_id=block_run.id, block_uuid=block_run.block_uuid),
        )

    def __schedule_integration_streams(self, block_runs: List[BlockRun] = None) -> None:
        """Schedule the integration streams for execution.

        This method schedules the integration streams for execution by adding jobs to the job
        manager. It determines the integration streams that need to be scheduled based on the
        provided block runs or the pipeline run's block runs. It filters the parallel and
        sequential streams to ensure only streams without corresponding integration stream jobs
        are scheduled. The method generates the necessary variables and runtime arguments for the
        pipeline execution. Jobs are added to the job manager to invoke the `run_integration_stream`
        function for parallel streams and the `run_integration_streams` function for sequential
        streams.

        Args:
            block_runs (List[BlockRun], optional): A list of block runs. Defaults to None.

        Returns:
            None
        """
        if block_runs is not None:
            block_runs_to_schedule = block_runs
        else:
            # Fetch all "in progress" blocks to handle crashed block runs
            block_runs_to_schedule = [
                b
                for b in self.pipeline_run.block_runs
                if b.status
                in [
                    BlockRun.BlockRunStatus.INITIAL,
                    BlockRun.BlockRunStatus.QUEUED,
                    BlockRun.BlockRunStatus.RUNNING,
                ]
            ]

        if len(block_runs_to_schedule) > 0:
            tags = self.build_tags()

            block_run_stream_ids = set()
            for br in block_runs_to_schedule:
                stream_id = br.block_uuid.split(':')[-2]
                if stream_id:
                    block_run_stream_ids.add(stream_id)

            filtered_streams = [
                s for s in self.streams if s['tap_stream_id'] in block_run_stream_ids
            ]
            parallel_streams = list(filter(lambda s: s.get('run_in_parallel'), filtered_streams))
            sequential_streams = list(
                filter(
                    lambda s: not s.get('run_in_parallel'),
                    filtered_streams,
                )
            )

            job_manager = get_job_manager()
            # Filter parallel streams so that we are only left with block runs for streams
            # that do not have a corresponding integration stream job.
            parallel_streams_to_schedule = []
            for stream in parallel_streams:
                tap_stream_id = stream.get('tap_stream_id')
                if not job_manager.has_integration_stream_job(
                    self.pipeline_run.id,
                    tap_stream_id,
                    logger=self.logger,
                    logging_tags=tags,
                ):
                    parallel_streams_to_schedule.append(stream)

            # Stop scheduling if there are no streams to schedule.
            if (
                not sequential_streams
                or job_manager.has_pipeline_run_job(
                    self.pipeline_run.id,
                    logger=self.logger,
                    logging_tags=tags,
                )
            ) and len(parallel_streams_to_schedule) == 0:
                return

            # Generate global variables and runtime arguments for pipeline execution.
            variables = self.pipeline_run.get_variables(
                extra_variables=get_extra_variables(self.pipeline),
            )

            pipeline_schedule = self.pipeline_run.pipeline_schedule
            schedule_interval = pipeline_schedule.schedule_interval
            if ScheduleType.API == pipeline_schedule.schedule_type:
                execution_date = utc_now()
            else:
                # This will be none if trigger is API type
                execution_date = pipeline_schedule.current_execution_date()

            end_date = None
            start_date = None
            date_diff = None

            if ScheduleInterval.ONCE == schedule_interval:
                end_date = variables.get('_end_date')
                start_date = variables.get('_start_date')
            elif ScheduleInterval.HOURLY == schedule_interval:
                date_diff = timedelta(hours=1)
            elif ScheduleInterval.DAILY == schedule_interval:
                date_diff = timedelta(days=1)
            elif ScheduleInterval.WEEKLY == schedule_interval:
                date_diff = timedelta(weeks=1)
            elif ScheduleInterval.MONTHLY == schedule_interval:
                date_diff = relativedelta(months=1)

            if date_diff is not None:
                end_date = (execution_date).isoformat()
                start_date = (execution_date - date_diff).isoformat()

            runtime_arguments = dict(
                _end_date=end_date,
                _execution_date=execution_date.isoformat(),
                _execution_partition=self.pipeline_run.execution_partition,
                _start_date=start_date,
            )

            executable_block_runs = [b.id for b in block_runs_to_schedule]

            self.logger.info(
                f'Start executing PipelineRun {self.pipeline_run.id}: '
                f'pipeline {self.pipeline.uuid}',
                **tags,
            )

            for stream in parallel_streams_to_schedule:
                tap_stream_id = stream.get('tap_stream_id')
                job_manager.add_job(
                    JobType.INTEGRATION_STREAM,
                    f'{self.pipeline_run.id}_{tap_stream_id}',
                    run_integration_stream,
                    # args
                    stream,
                    set(executable_block_runs),
                    tags,
                    runtime_arguments,
                    self.pipeline_run.id,
                    variables,
                )

            if (
                job_manager.has_pipeline_run_job(
                    self.pipeline_run.id,
                    logger=self.logger,
                    logging_tags=tags,
                )
                or len(sequential_streams) == 0
            ):
                return

            job_manager.add_job(
                JobType.PIPELINE_RUN,
                self.pipeline_run.id,
                run_integration_streams,
                # args
                sequential_streams,
                set(executable_block_runs),
                tags,
                runtime_arguments,
                self.pipeline_run.id,
                variables,
            )

    def __schedule_pipeline(self) -> None:
        """Schedule the pipeline run for execution.

        This method schedules the pipeline run for execution by adding a job to the job manager.
        If a job for the pipeline run already exists, the method returns without scheduling a new
        job. The job added to the job manager invokes the `run_pipeline` function with the
        pipeline run ID, variables, and tags as arguments.

        Returns:
            None
        """
        job_manager = get_job_manager()
        if job_manager.has_pipeline_run_job(
            self.pipeline_run.id,
            logger=self.logger,
            logging_tags=self.build_tags(),
        ):
            return
        self.logger.info(
            f'Start a process for PipelineRun {self.pipeline_run.id}',
            **self.build_tags(),
        )
        if PipelineType.STREAMING != self.pipeline.type:
            # Reset crashed block runs to INITIAL status
            self.__fetch_crashed_block_runs()
        job_manager.add_job(
            JobType.PIPELINE_RUN,
            self.pipeline_run.id,
            run_pipeline,
            # args
            self.pipeline_run.id,
            self.pipeline_run.get_variables(),
            self.build_tags(),
            # The trigger's setting. Without it the process stopped at the first failed
            # block, and the scheduler started another for the remaining branches.
            allow_blocks_to_fail=self.allow_blocks_to_fail,
        )

    def __fetch_crashed_block_runs(self) -> None:
        """Fetch and handle crashed block runs.

        This method fetches the running or queued block runs of the pipeline run and checks if
        their corresponding job is still active. If a job is no longer active, the status of the
        block run is updated to 'INITIAL' to indicate that it needs to be re-executed. A list of
        crashed block runs is returned.

        Returns:
            List[BlockRun]: A list of crashed block runs.
        """
        self.__refresh_block_runs()
        running_or_queued_block_runs = [
            b
            for b in self.pipeline_run.block_runs
            if b.status
            in [
                BlockRun.BlockRunStatus.RUNNING,
                BlockRun.BlockRunStatus.QUEUED,
            ]
        ]
        job_manager = get_job_manager()
        launcher = _launcher(job_manager)
        crashed_runs = []
        for br in running_or_queued_block_runs:
            # Read before the job check: the block's process can complete the block run and
            # exit in between, and a reload would see that.
            expected = br.status
            if job_manager.has_block_run_job(
                br.id,
                logger=self.logger,
                logging_tags=self.build_tags(block_run=br),
            ):
                continue
            metrics = dict(br.metrics or {})
            message = None
            note = outage_note(br.id) if br.status == BlockRun.BlockRunStatus.RUNNING else None
            if note and (note.get('attempt') or 0) != (br.attempt or 0):
                # Left by an earlier attempt of this block run (it was retried since).
                clear_outage_note(br.id)
                note = None
            if note:
                # Its worker ran the block, then could not reach the database to record the
                # result: running it again could repeat its side effects (L-278).
                message = (
                    f'The metadata database could not be reached for {note.get("waited")} s '
                    f'after this block ran ({note.get("what")}: {note.get("error")}). It is '
                    'not run again, because its side effects may be done; retry the block run '
                    'to run it again.'
                )
            elif metrics.get('controller'):
                # A data integration controller's job ends while the block runs it created
                # still run; it runs again on each pass until they finish. Counted as a
                # crash, a sync longer than three passes failed.
                pass
            elif br.status == BlockRun.BlockRunStatus.RUNNING:
                launched_by = metrics.get('launched_by')
                if launcher and launched_by and launched_by != launcher:
                    # The scheduler process that ran it stopped (a restart, a deploy, a
                    # lost replica); the block itself did not crash.
                    metrics['interruptions'] = int(metrics.get('interruptions') or 0) + 1
                    self.logger.warning(
                        f'BlockRun {br.id} (block_uuid: {br.block_uuid}) was interrupted '
                        f'when the scheduler that ran it ({launched_by}) stopped; it runs '
                        'again.',
                        **self.build_tags(block_run_id=br.id, block_uuid=br.block_uuid),
                    )
                    if metrics['interruptions'] >= BLOCK_RUN_MAX_INTERRUPTIONS:
                        message = (
                            f'The scheduler running this block stopped '
                            f'{metrics["interruptions"]} times while it ran.'
                        )
                else:
                    # Its process died while the block ran: out of memory, a crash in
                    # native code, or a kill. Such a block was run again with no limit, so
                    # one that runs out of memory restarted forever.
                    metrics['crashes'] = int(metrics.get('crashes') or 0) + 1
                    disk_full = _full_disk(self.pipeline.variables_dir)
                    if disk_full:
                        metrics['disk_full'] = disk_full
            if message is None and int(metrics.get('crashes') or 0) >= BLOCK_RUN_MAX_CRASHES:
                message = (
                    f'The process died while this block ran, {metrics["crashes"]} times. '
                    + _crash_cause(metrics)
                )
            # Conditional: a plain update set a block run completed meanwhile back to INITIAL
            # and the block ran a second time; in the soak test an exporter wrote its rows
            # twice.
            if message is not None:
                metrics['error'] = dict(error=message, message=message)
                if self.__update_while(
                    br,
                    expected,
                    completed_at=datetime.now(tz=pytz.UTC),
                    metrics=metrics,
                    status=BlockRun.BlockRunStatus.FAILED,
                ):
                    self.logger.error(
                        f'BlockRun {br.id} (block_uuid: {br.block_uuid}) failed: {message}',
                        **self.build_tags(block_run_id=br.id, block_uuid=br.block_uuid),
                    )
                    if note:
                        clear_outage_note(br.id)
                continue
            if self.__update_while(
                br, expected, metrics=metrics, status=BlockRun.BlockRunStatus.INITIAL,
            ):
                crashed_runs.append(br)

        return crashed_runs

    def __run_heartbeat(self) -> None:
        load1, load5, load15, cpu_count = get_compute()
        cpu_usage = load15 / cpu_count if cpu_count else None

        free_memory, used_memory, total_memory = get_memory()
        memory_usage = used_memory / total_memory if total_memory else None

        tags = self.build_tags(
            cpu=load15,
            cpu_total=cpu_count,
            cpu_usage=cpu_usage,
            memory=used_memory,
            memory_total=total_memory,
            memory_usage=memory_usage,
        )

        self.logger.info(
            f'Pipeline {self.pipeline.uuid} for run {self.pipeline_run.id} '
            f'in schedule {self.pipeline_run.pipeline_schedule_id} is alive.',
            **tags,
        )

        if (
            memory_usage
            and memory_usage >= MEMORY_USAGE_MAXIMUM
            and ExecutorFactory.get_default_executor_type() == ExecutorType.LOCAL_PYTHON
        ):
            self.memory_usage_failure(tags=tags)


def on_pipeline_run_cancelled(
    job_id: int,
    pipeline_run_id: int,
    cancelled_block_run_ids: List,
):
    job = GenericJob.get_by_id(job_id)
    if job.status not in [
        GenericJob.JobStatus.INITIAL,
        GenericJob.JobStatus.QUEUED,
        GenericJob.JobStatus.RUNNING,
    ]:
        return
    job.mark_running()

    if not pipeline_run_id:
        job.mark_failed(
            metadata=dict(
                error_message='Pipeline run id is not provided in the job.',
            ),
        )
        return
    if not cancelled_block_run_ids:
        job.mark_failed(
            metadata=dict(
                error_message='Cancelled block run ids are not provided in the job.',
            ),
        )
        return

    try:
        # Run callback blocks for cancelled block runs
        pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
        if not pipeline_run:
            raise Exception(f'Fail to retrieve pipeline run with id {pipeline_run_id}')
        pipeline_schedule = pipeline_run.pipeline_schedule
        pipeline = get_pipeline_from_platform(
            pipeline_run.pipeline_uuid,
            repo_path=pipeline_schedule.repo_path if pipeline_schedule else None,
        )
        if pipeline_run.status != PipelineRun.PipelineRunStatus.CANCELLED:
            job.mark_failed(
                metadata=dict(
                    error_message=f'Pipeline run {pipeline_run_id} is not in cancelled status.',
                ),
            )
            return
        for block_run_id in cancelled_block_run_ids:
            block_run = BlockRun.get_by_id(block_run_id)
            if not block_run:
                continue
            if block_run.status != BlockRun.BlockRunStatus.CANCELLED:
                continue
            ExecutorFactory.get_block_executor(
                pipeline,
                block_run.block_uuid,
                block_run_id=block_run.id,
                execution_partition=pipeline_run.execution_partition,
                executor_type=ExecutorType.LOCAL_PYTHON,
            ).execute_callback(
                callback='on_cancelled',
                global_vars=pipeline_run.get_variables(),
                logging_tags=None,
                pipeline_run=pipeline_run,
                block_run_id=block_run_id,
            )
    except Exception as e:
        job.mark_failed(
            metadata=dict(
                error_message=f'Failed to run pipeline run cancellation hook: {e}.',
            ),
        )
        return
    job.mark_completed()


def run_integration_streams(
    streams: List[Dict],
    *args,
):
    for stream in streams:
        run_integration_stream(stream, *args)


@in_project_folder()
def run_integration_stream(
    stream: Dict,
    executable_block_runs: Set[int],
    tags: Dict,
    runtime_arguments: Dict,
    pipeline_run_id: int,
    variables: Dict,
):
    """Run an integration stream within the pipeline.

    This method executes an integration stream within the pipeline run. It iterates through each
    stream and executes the corresponding block runs in order. It handles the configuration
    and execution of the data loader, transformer blocks, and data exporter. Metrics calculation is
    performed for the stream if applicable.

    Args:
        stream (Dict): The configuration of the integration stream.
        executable_block_runs (Set[int]): A set of executable block run IDs.
        tags (Dict): A dictionary of tags for logging.
        runtime_arguments (Dict): A dictionary of runtime arguments.
        pipeline_run_id (int): The ID of the pipeline run.
        variables (Dict): A dictionary of variables.
    """
    pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
    pipeline_scheduler = PipelineScheduler(pipeline_run)
    pipeline = pipeline_scheduler.pipeline
    data_loader_block = pipeline.data_loader
    data_exporter_block = pipeline.data_exporter

    tap_stream_id = stream['tap_stream_id']
    destination_table = stream.get('destination_table', tap_stream_id)

    # all_block_runs is a list of all block runs for the pipeline run
    all_block_runs = BlockRun.query.filter(BlockRun.pipeline_run_id == pipeline_run.id)
    # block_runs is a list of all executable blocks runs for the pipeline run
    block_runs = list(filter(lambda br: br.id in executable_block_runs, all_block_runs))

    # block_runs_for_stream is a list of block runs for the specified stream
    block_runs_for_stream = list(filter(lambda br: tap_stream_id in br.block_uuid, block_runs))
    if len(block_runs_for_stream) == 0:
        return

    indexes = [0]
    for br in block_runs_for_stream:
        parts = br.block_uuid.split(':')
        if len(parts) >= 3:
            indexes.append(int(parts[2]))
    max_index = max(indexes)

    all_block_runs_for_stream = list(
        filter(
            lambda br: tap_stream_id in br.block_uuid,
            all_block_runs,
        )
    )
    all_indexes = [0]
    for br in all_block_runs_for_stream:
        # Block run block uuid foramt: "{block_uuid}:{stream_name}:{index}"
        parts = br.block_uuid.split(':')
        if len(parts) >= 3:
            all_indexes.append(int(parts[2]))
    max_index_for_stream = max(all_indexes)

    # Streams can be split up into multiple parts if the source has a large amount of
    # data. Loop through each part of the stream, and execute the blocks runs.
    for idx in range(max_index + 1):
        block_runs_in_order = []
        current_block = data_loader_block

        while True:
            block_runs_in_order.append(
                find(
                    lambda b: (
                        b.block_uuid == f'{current_block.uuid}:{tap_stream_id}:{idx}'  # noqa: B023
                    ),
                    all_block_runs,
                )
            )
            downstream_blocks = current_block.downstream_blocks
            if len(downstream_blocks) == 0:
                break
            current_block = downstream_blocks[0]

        data_loader_uuid = f'{data_loader_block.uuid}:{tap_stream_id}:{idx}'
        data_exporter_uuid = f'{data_exporter_block.uuid}:{tap_stream_id}:{idx}'

        data_loader_block_run = find(
            lambda b, u=data_loader_uuid: b.block_uuid == u,
            all_block_runs,
        )
        data_exporter_block_run = find(
            lambda b, u=data_exporter_uuid: b.block_uuid == u,
            block_runs_for_stream,
        )
        if not data_loader_block_run or not data_exporter_block_run:
            continue

        transformer_block_runs = [
            br
            for br in block_runs_in_order
            if (
                br.block_uuid not in [data_loader_uuid, data_exporter_uuid]
                and br.id in executable_block_runs
            )
        ]

        index = stream.get('index', idx)

        # Create config for the block runs. This metadata will be passed into the
        # block before block execution.
        shared_dict = dict(
            destination_table=destination_table,
            index=index,
            is_last_block_run=(index == max_index_for_stream),
            selected_streams=[
                tap_stream_id,
            ],
        )
        block_runs_and_configs = (
            [
                (data_loader_block_run, shared_dict),
            ]
            + [(br, shared_dict) for br in transformer_block_runs]
            + [
                (data_exporter_block_run, shared_dict),
            ]
        )
        if len(executable_block_runs) == 1 and data_exporter_block_run.id in executable_block_runs:
            block_runs_and_configs = block_runs_and_configs[-1:]
        elif data_loader_block_run.id not in executable_block_runs:
            block_runs_and_configs = block_runs_and_configs[1:]

        block_failed = False
        for _, tup in enumerate(block_runs_and_configs):
            block_run, template_runtime_configuration = tup

            tags_updated = merge_dict(
                tags,
                dict(
                    block_run_id=block_run.id,
                    block_uuid=block_run.block_uuid,
                ),
            )

            if block_failed:
                block_run.update(
                    status=BlockRun.BlockRunStatus.UPSTREAM_FAILED,
                )
                continue

            pipeline_run.refresh()
            if pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
                return

            block_run.update(
                started_at=datetime.now(tz=pytz.UTC),
                status=BlockRun.BlockRunStatus.RUNNING,
            )
            pipeline_scheduler.logger.info(
                f'Start a process for BlockRun {block_run.id}',
                **tags_updated,
            )

            try:
                run_block(
                    pipeline_run_id,
                    block_run.id,
                    variables,
                    tags_updated,
                    pipeline_type=PipelineType.INTEGRATION,
                    verify_output=False,
                    # Not retry for data integration pipeline blocks
                    retry_config=dict(retries=0),
                    runtime_arguments=runtime_arguments,
                    schedule_after_complete=False,
                    template_runtime_configuration=template_runtime_configuration,
                )
            except Exception as e:
                if pipeline_scheduler.allow_blocks_to_fail:
                    block_failed = True
                else:
                    raise e
            else:
                tags2 = merge_dict(
                    tags_updated.get('tags', {}),
                    dict(
                        destination_table=destination_table,
                        index=index,
                        stream=tap_stream_id,
                    ),
                )
                if f'{data_loader_block.uuid}:{tap_stream_id}' in block_run.block_uuid:
                    calculate_source_metrics(
                        pipeline_run,
                        block_run,
                        pipeline,
                        stream=tap_stream_id,
                        logger=pipeline_scheduler.logger,
                        logging_tags=merge_dict(tags_updated, dict(tags=tags2)),
                    )
                elif f'{data_exporter_block.uuid}:{tap_stream_id}' in block_run.block_uuid:
                    calculate_destination_metrics(
                        pipeline_run,
                        block_run,
                        pipeline,
                        stream=tap_stream_id,
                        logger=pipeline_scheduler.logger,
                        logging_tags=merge_dict(tags_updated, dict(tags=tags2)),
                    )


SCHEDULE_LOCK_SECONDS = 60


# metadata.yaml parsed once per change: admission reads it for every block run it queues.
_metadata: Dict[str, tuple] = {}


def _project_metadata(repo_path: str) -> Dict:
    """The project's metadata.yaml as written, with settings RepoConfig does not keep."""
    import yaml

    path = os.path.join(repo_path, 'metadata.yaml')
    try:
        stat = os.stat(path)
        version = (stat.st_mtime_ns, stat.st_size)
        cached = _metadata.get(path)
        if cached and cached[0] == version:
            return cached[1]
        with open(path, encoding='utf-8') as file:
            config = yaml.safe_load(file) or {}
    except (OSError, yaml.YAMLError):
        return {}
    _metadata[path] = (version, config)
    return config


# Peaks of recent block runs by (pipeline, block): read once a minute per scheduler, not at
# every admission.
_PEAKS_SECONDS = 60
_peaks: Dict[tuple, tuple] = {}


def _recent_memory_peaks(pipeline_uuid: str, block_uuid: str) -> List[int]:
    """The memory peaks of the block's last completed runs, newest first."""
    from mage_ai.orchestration.resources import LEARNED_RUNS

    key = (pipeline_uuid, block_uuid)
    cached = _peaks.get(key)
    if cached and time.monotonic() - cached[0] < _PEAKS_SECONDS:
        return cached[1]
    rows = (
        BlockRun.query.join(PipelineRun, BlockRun.pipeline_run_id == PipelineRun.id)
        .filter(
            PipelineRun.pipeline_uuid == pipeline_uuid,
            BlockRun.block_uuid == block_uuid,
            BlockRun.status == BlockRun.BlockRunStatus.COMPLETED,
        )
        .order_by(BlockRun.id.desc())
        .limit(LEARNED_RUNS * 2)
        .all()
    )
    peaks = [int((b.metrics or {}).get('memory_peak') or 0) for b in rows]
    peaks = [p for p in peaks if p][:LEARNED_RUNS]
    _peaks[key] = (time.monotonic(), peaks)
    return peaks


def _record_memory_peak(block_run: BlockRun, peak: int) -> None:
    """Keeps the block run's memory peak with its metrics, for learned reservations."""
    if not peak:
        return
    try:
        block_run.refresh()
        block_run.update(metrics=dict(block_run.metrics or {}, memory_peak=int(peak)))
    except Exception as error:
        logger.warning(f'The memory peak of block run {block_run.id} was not recorded: {error}')


def _launcher(job_manager) -> Optional[str]:
    """The scheduler process the job manager's queue belongs to, as HOST_<host>_PID_<pid>."""
    client_id = getattr(getattr(job_manager, 'queue', None), 'client_id', None)
    return client_id if isinstance(client_id, str) else None


# Times a block run's process may die while it runs before the block run fails.
BLOCK_RUN_MAX_CRASHES = int(os.getenv('MAGE_BLOCK_RUN_MAX_CRASHES') or 3)
# Scheduler stops (restarts, deploys) while a block runs before the block run fails.
BLOCK_RUN_MAX_INTERRUPTIONS = int(os.getenv('MAGE_BLOCK_RUN_MAX_INTERRUPTIONS') or 10)


@in_project_folder()
def run_block(
    pipeline_run_id: int,
    block_run_id: int,
    variables: Dict,
    tags: Dict,
    input_from_output: Dict = None,
    pipeline_type: PipelineType = None,
    verify_output: bool = True,
    retry_config: Dict = None,
    runtime_arguments: Dict = None,
    schedule_after_complete: bool = False,
    template_runtime_configuration: Dict = None,
    block_run_dicts: List[Dict] = None,
    claim: bool = False,
) -> Any:
    """Execute a block within a pipeline run.
    Only run block that's with INITIAL or QUEUED status.

    With claim, as the scheduler enqueues it, the block run starts only if this worker
    claims it (INITIAL or QUEUED to RUNNING, while the pipeline run is RUNNING), and the
    worker's status writes apply only while its claim's attempt is the block run's.

    Args:
        pipeline_run_id (int): The ID of the pipeline run.
        block_run_id (int): The ID of the block run.
        variables (Dict): A dictionary of variables.
        tags (Dict): A dictionary of tags for logging.
        input_from_output (Dict, optional): A dictionary mapping input names to output names.
        pipeline_type (PipelineType, optional): The type of pipeline.
        verify_output (bool, optional): Flag indicating whether to verify the output.
        retry_config (Dict, optional): A dictionary containing retry configuration.
        runtime_arguments (Dict, optional): A dictionary of runtime arguments. Used by data
            integration pipeline.
        schedule_after_complete (bool, optional): Flag indicating whether to schedule after
            completion.
        template_runtime_configuration (Dict, optional): A dictionary of template runtime
            configuration. Used by data integration pipeline.

    Returns:
        Any: The result of executing the block.
    """

    pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
    if pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
        return {}

    attempt = None
    if claim:
        from mage_ai.orchestration.fusion import claim_block_run

        attempt = claim_block_run(block_run_id, pipeline_run_id)
        if attempt is None:
            # Cancelled, timed out, reset or claimed by another worker since it was queued.
            return {}
        block_run = BlockRun.get_by_id(block_run_id)
    else:
        block_run = BlockRun.get_by_id(block_run_id)
        if block_run.status not in [
            BlockRun.BlockRunStatus.INITIAL,
            BlockRun.BlockRunStatus.QUEUED,
            BlockRun.BlockRunStatus.RUNNING,
        ]:
            return {}

        block_run_data = dict(status=BlockRun.BlockRunStatus.RUNNING)
        if not block_run.started_at or (
            block_run.metrics and not block_run.metrics.get('controller')
        ):
            block_run_data['started_at'] = datetime.now(tz=pytz.UTC)

        block_run.update(**block_run_data)

    # Thread pools and GPUs within what the block run holds (resources.py); this process
    # runs only this job.
    from mage_ai.orchestration.resources import apply_environment

    apply_environment((block_run.metrics or {}).get('resources'))

    pipeline_scheduler = PipelineScheduler(pipeline_run)
    if attempt is not None:
        pipeline_scheduler.attempts[block_run.id] = attempt
    pipeline_schedule = pipeline_run.pipeline_schedule
    pipeline = pipeline_scheduler.pipeline

    pipeline_scheduler.logger.info(
        f'Execute PipelineRun {pipeline_run.id}, BlockRun {block_run.id}: '
        f'pipeline {pipeline.uuid} block {block_run.block_uuid}',
        **tags,
    )

    if schedule_after_complete:
        on_complete = pipeline_scheduler.on_block_complete
    else:
        on_complete = pipeline_scheduler.on_block_complete_without_schedule

    execution_partition = pipeline_run.execution_partition
    block_uuid = block_run.block_uuid
    block = pipeline.get_block(block_uuid)

    if block and retry_config is None:
        repo_path = None
        if project_platform_activated() and pipeline_schedule and pipeline_schedule.repo_path:
            repo_path = pipeline_schedule.repo_path
        else:
            repo_path = get_repo_path()
        retry_config = resolve_retry_config(
            get_repo_config(repo_path=repo_path).retry_config,
            pipeline.retry_config,
            block.retry_config,
        )

    from mage_ai.orchestration.resources import track_memory_peak

    peak = track_memory_peak()
    try:
        with peak, attempt_fence.holding(block_run.id, attempt):
            return ExecutorFactory.get_block_executor(
                pipeline,
                block_uuid,
                block_run_id=block_run.id,
                execution_partition=execution_partition,
            ).execute(
                block_run_id=block_run.id,
                global_vars=variables,
                input_from_output=input_from_output,
                on_complete=on_complete,
                on_failure=pipeline_scheduler.on_block_failure,
                pipeline_run_id=pipeline_run_id,
                retry_config=retry_config,
                runtime_arguments=runtime_arguments,
                tags=tags,
                template_runtime_configuration=template_runtime_configuration,
                verify_output=verify_output,
                block_run_dicts=block_run_dicts,
            )
    finally:
        _record_memory_peak(block_run, peak.bytes)


@in_project_folder()
def run_stage(
    pipeline_run_id: int,
    block_run_ids: List[int],
    variables: Dict,
    tags: Dict,
) -> None:
    """
    Runs a stage: a chain of block runs in this process, each block receiving the
    previous block's output from memory when storage would give it the same value.
    Each block run keeps its status, logs, retries and stored output.

    A block run starts only once claimed: the first while it is still waiting, each
    next one in the same transaction that completes the one before, and only while the
    pipeline run is still running. The stage stops when a claim fails (the run was
    cancelled or the block run was handled elsewhere), when a block fails or its
    condition fails, when its process holds too much memory, or when a block leaves a
    thread running. The block runs after that stay INITIAL, and the scheduler handles
    them as any other block runs.
    """
    from mage_ai.data_preparation.models.block import plans
    from mage_ai.data_preparation.models.constants import BlockLanguage
    from mage_ai.orchestration import fusion, planning
    from mage_ai.orchestration.queue.process_queue import register_job_alias

    pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
    if pipeline_run is None or pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
        return
    first_attempt = fusion.claim_first(block_run_ids[0], pipeline_run_id) if block_run_ids else None
    if first_attempt is None:
        return

    pipeline_scheduler = PipelineScheduler(pipeline_run)
    pipeline_scheduler.attempts[block_run_ids[0]] = first_attempt
    # The scheduler process that launched this stage launched each block run it claims.
    launched_by = (BlockRun.get_by_id(block_run_ids[0]).metrics or {}).get('launched_by')
    pipeline = pipeline_scheduler.pipeline
    pipeline_schedule = pipeline_run.pipeline_schedule
    stage = f'{pipeline_run_id}_{block_run_ids[0]}'
    if project_platform_activated() and pipeline_schedule and pipeline_schedule.repo_path:
        repo_config = get_repo_config(repo_path=pipeline_schedule.repo_path)
    else:
        repo_config = get_repo_config(repo_path=get_repo_path())

    previous_output = None
    # The plan's segments, built when the stage first has a block that may compile.
    stage_plan = None
    for index, block_run_id in enumerate(block_run_ids):
        block_run = BlockRun.get_by_id(block_run_id)
        block_uuid = block_run.block_uuid
        block = pipeline.get_block(block_uuid)
        next_id = block_run_ids[index + 1] if index + 1 < len(block_run_ids) else None
        state = fusion.ProcessState()
        claimed_next = dict(value=False)
        member_tags = merge_dict(tags, dict(
            block_run_id=block_run_id,
            block_uuid=block_uuid,
            stage=stage,
        ))

        def on_complete(
            completed_uuid: str,
            metrics: Dict = None,
            block_run_id=block_run_id,
            next_id=next_id,
            state=state,
            member_tags=member_tags,
            claimed_next=claimed_next,
        ) -> None:
            if next_id is not None:
                threads = state.threads_left_running()
                if threads:
                    pipeline_scheduler.logger.warning(
                        f'Block {completed_uuid} left threads running '
                        f'({", ".join(t.name for t in threads)}); the next block starts '
                        'in a new stage.',
                        **member_tags,
                    )
                    next_id = None
                elif fusion.over_memory_limit():
                    pipeline_scheduler.logger.info(
                        f'The stage holds more than {fusion.MAX_MEMORY_SHARE:.0%} of the '
                        'memory; the next block starts in a new stage.',
                        **member_tags,
                    )
                    next_id = None
            if next_id is not None:
                # The next block run points at this process before it is RUNNING, so
                # crash detection, timeouts and cancellation find this job for it.
                register_job_alias(f'{JobType.BLOCK_RUN}_{next_id}')
            recorded, next_attempt = fusion.complete_and_claim(
                block_run_id, next_id, pipeline_run_id, metrics,
                attempt=pipeline_scheduler.attempts.get(block_run_id),
            )
            if not recorded:
                pipeline_scheduler.logger.warning(
                    f'BlockRun {block_run_id} (block_uuid: {completed_uuid}) was superseded '
                    'while this stage ran it; its result is discarded and the stage stops.',
                    **member_tags,
                )
                claimed_next['value'] = False
                return
            claimed_next['value'] = next_attempt is not None
            if next_attempt is not None:
                pipeline_scheduler.attempts[next_id] = next_attempt
                if launched_by:
                    next_run = BlockRun.get_by_id(next_id)
                    next_run.update(metrics=dict(next_run.metrics or {}, launched_by=launched_by))
            pipeline_scheduler.logger.info(
                f'BlockRun {block_run_id} (block_uuid: {completed_uuid}) completes.',
                **member_tags,
            )

        retry_config = resolve_retry_config(
            repo_config.retry_config,
            pipeline.retry_config,
            block.retry_config if block else None,
        )
        outputs_cache = None
        if previous_output is not None:
            outputs_cache = {previous_output[0]: previous_output[1]}
        previous_output = None
        pipeline_scheduler.logger.info(
            f'Execute PipelineRun {pipeline_run_id}, BlockRun {block_run_id}: pipeline '
            f'{pipeline.uuid} block {block_uuid}, in stage {stage}',
            **member_tags,
        )
        result = None
        # A Rust or R block followed in the stage by a block of its language may return a
        # plan, which that block extends: the chain runs once, compiled; a DuckDB SQL block
        # may become a view its next block reads (plans.py).
        next_block = None
        if next_id is not None and block is not None and block.language in (
            BlockLanguage.RUST, BlockLanguage.R, BlockLanguage.SQL,
        ):
            following_uuid = BlockRun.get_by_id(next_id).block_uuid
            if stage_plan is None:
                stage_plan = planning.plan_pipeline(pipeline, groups=True)
            if stage_plan.in_segment_with(block_uuid, following_uuid):
                next_block = following_uuid
        try:
            with plans.stage_context(next_block, pipeline_run_id), attempt_fence.holding(
                block_run_id, pipeline_scheduler.attempts.get(block_run_id),
            ):
                result = ExecutorFactory.get_block_executor(
                    pipeline,
                    block_uuid,
                    block_run_id=block_run_id,
                    execution_partition=pipeline_run.execution_partition,
                ).execute(
                    block_run_id=block_run_id,
                    block_run_outputs_cache=outputs_cache,
                    fused=True,
                    global_vars=fusion.member_variables(variables),
                    on_complete=on_complete,
                    on_failure=pipeline_scheduler.on_block_failure,
                    pipeline_run_id=pipeline_run_id,
                    retry_config=retry_config,
                    tags=member_tags,
                )
        except Exception as error:
            # The block run is FAILED and its error stored; the block runs after it
            # stay INITIAL for the scheduler.
            _not_run_after_chain_failure(
                pipeline_scheduler, plans, error, block_run_ids[:index + 1], pipeline_run_id,
            )
            return
        finally:
            outputs_cache = None
            fusion.release_block(block)
            state.restore()

        if not claimed_next['value']:
            return
        output = result.get('output') if isinstance(result, dict) else None
        if fusion.passes_in_memory(output):
            previous_output = (block_uuid, output)
        result = output = None


def _not_run_after_chain_failure(
    pipeline_scheduler, plans, error: Exception, block_run_ids: List[int], pipeline_run_id: int,
) -> None:
    """
    A block that ran a compiled chain fails when an earlier block of the chain fails, but
    its own code never ran. It and the planned blocks after the failed one end as block
    by block they would: cancelled, or upstream failed when blocks may fail.
    """
    failure = error
    while failure is not None and not isinstance(failure, plans.ChainFailure):
        failure = failure.__cause__ or failure.__context__
    if failure is None or not failure.block_uuid:
        return
    status = BlockRun.BlockRunStatus.UPSTREAM_FAILED \
        if pipeline_scheduler.allow_blocks_to_fail else BlockRun.BlockRunStatus.CANCELLED
    runs = [BlockRun.get_by_id(i) for i in block_run_ids]
    uuids = [r.block_uuid for r in runs]
    if failure.block_uuid not in uuids[:-1]:
        return
    for block_run in runs[uuids.index(failure.block_uuid) + 1:]:
        if block_run.pipeline_run_id == pipeline_run_id and block_run.status in (
            BlockRun.BlockRunStatus.FAILED, BlockRun.BlockRunStatus.CANCELLED,
            BlockRun.BlockRunStatus.COMPLETED,
        ):
            block_run.update(status=status)


@in_project_folder()
def run_pipeline(
    pipeline_run_id: int,
    variables: Dict,
    tags: Dict,
    allow_blocks_to_fail: bool = False,
):
    pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
    pipeline_scheduler = PipelineScheduler(pipeline_run)
    pipeline = pipeline_scheduler.pipeline
    pipeline_scheduler.logger.info(
        f'Execute PipelineRun {pipeline_run.id}: ' f'pipeline {pipeline.uuid}', **tags
    )
    executor_type = ExecutorFactory.get_pipeline_executor_type(pipeline)
    try:
        pipeline_run.update(executor_type=executor_type)
    except Exception:
        traceback.print_exc()
    ExecutorFactory.get_pipeline_executor(
        pipeline,
        execution_partition=pipeline_run.execution_partition,
        executor_type=executor_type,
    ).execute(
        allow_blocks_to_fail=allow_blocks_to_fail,
        global_vars=variables,
        pipeline_run_id=pipeline_run_id,
        tags=tags,
    )


def configure_pipeline_run_payload(
    pipeline_schedule: PipelineSchedule,
    pipeline_type: PipelineType,
    payload: Dict = None,
    pipeline: Pipeline = None,
) -> Tuple[Dict, bool]:
    if payload is None:
        payload = dict()

    if not payload.get('variables'):
        payload['variables'] = {}

    # Typed run variables (run_variables.py): a wrong or missing value refuses the run
    # here, with every problem named, and values sent as text become their type.
    from mage_ai.orchestration.run_variables import check_run

    if pipeline is None:
        pipeline = Pipeline.get(
            pipeline_schedule.pipeline_uuid, repo_path=pipeline_schedule.repo_path,
        )
    payload['variables'] = check_run(
        pipeline, pipeline_schedule.variables, payload['variables'],
    )

    payload['pipeline_schedule_id'] = pipeline_schedule.id
    payload['pipeline_uuid'] = pipeline_schedule.pipeline_uuid
    execution_date = payload.get('execution_date')
    if execution_date is None:
        payload['execution_date'] = utc_now()
    elif not isinstance(execution_date, datetime):
        payload['execution_date'] = datetime.fromisoformat(execution_date)
    if payload['execution_date'].tzinfo is not None:
        # The run's partition folder is named from this clock: in UTC, as it is stored
        # (L-253). A date with an offset gave a folder in the caller's local time.
        payload['execution_date'] = payload['execution_date'].astimezone(pytz.UTC)

    # Set execution_partition in variables; a partition's run has its partition's folder,
    # whichever trigger runs it (orchestration/partitions.py).
    if payload.get('partition'):
        from mage_ai.orchestration.partitions import folder

        payload['variables']['execution_partition'] = folder(payload['partition'])
    else:
        payload['variables']['execution_partition'] = os.sep.join([
            str(pipeline_schedule.id),
            payload['execution_date'].strftime(format='%Y%m%dT%H%M%S_%f'),
        ])

    is_integration = PipelineType.INTEGRATION == pipeline_type
    if is_integration:
        payload['create_block_runs'] = False

    return payload, is_integration


@safe_db_query
def retry_pipeline_run(
    pipeline_run: Dict,
    repo_path: str,
) -> 'PipelineRun':
    pipeline_uuid = pipeline_run['pipeline_uuid']
    pipeline = Pipeline.get(pipeline_uuid, check_if_exists=True, repo_path=repo_path)
    if pipeline is None or not pipeline.is_valid_pipeline(pipeline.dir_path):
        raise Exception(f'Pipeline {pipeline_uuid} is not a valid pipeline.')

    pipeline_schedule_id = pipeline_run['pipeline_schedule_id']
    pipeline_run_model = PipelineRun(
        id=pipeline_run['id'],
        pipeline_schedule_id=pipeline_schedule_id,
        pipeline_uuid=pipeline_uuid,
    )
    execution_date = datetime.fromisoformat(pipeline_run['execution_date'])
    new_pipeline_run = pipeline_run_model.create(
        backfill_id=pipeline_run.get('backfill_id'),
        create_block_runs=False,
        execution_date=execution_date,
        event_variables=pipeline_run.get('event_variables', {}),
        pipeline_schedule_id=pipeline_schedule_id,
        pipeline_uuid=pipeline_run_model.pipeline_uuid,
        variables=pipeline_run.get('variables', {}),
    )
    return new_pipeline_run


def stop_pipeline_run(
    pipeline_run: PipelineRun,
    pipeline: Pipeline = None,
    status: PipelineRun.PipelineRunStatus = PipelineRun.PipelineRunStatus.CANCELLED,
) -> None:
    """Stop a pipeline run.

    This function stops a pipeline run by cancelling the pipeline run and its
    associated block runs. If a pipeline object is provided, it also kills the jobs
    associated with the pipeline run and its integration streams if applicable.

    Args:
        pipeline_run (PipelineRun): The pipeline run to stop.
        pipeline (Pipeline, optional): The pipeline associated with the pipeline run.
            Defaults to None.

    Returns:
        None
    """
    if pipeline_run.status not in [
        PipelineRun.PipelineRunStatus.INITIAL,
        PipelineRun.PipelineRunStatus.RUNNING,
    ]:
        return

    # Update pipeline run status to cancelled
    pipeline_run.update(status=status)


    # Cancel all the block runs
    cancel_block_runs_and_jobs(pipeline_run, pipeline)

    # And the runs its blocks started with trigger_pipeline, which ran on (#5641).
    from mage_ai.orchestration.run_lineage import active_children

    for child in active_children(pipeline_run.id):
        try:
            stop_pipeline_run(child, child.pipeline, status=status)
        except Exception as error:
            print(f'[WARNING] Could not stop pipeline run {child.id}: {error}')


def cancel_block_runs_and_jobs(
    pipeline_run: PipelineRun,
    pipeline: Pipeline = None,
) -> None:
    """Cancel in progress block runs and jobs for a pipeline run.

    This function cancels blocks runs for the pipeline run. If a pipeline object
    is provided, it also kills the jobs associated with the pipeline run and its
    integration streams if applicable.

    Args:
        pipeline_run (PipelineRun): The pipeline run to stop.
        pipeline (Pipeline, optional): The pipeline associated with the pipeline run.
            Defaults to None.

    Returns:
        None
    """
    block_runs_to_cancel = []
    running_blocks = []
    for b in pipeline_run.block_runs:
        if b.status in [
            BlockRun.BlockRunStatus.INITIAL,
            BlockRun.BlockRunStatus.QUEUED,
            BlockRun.BlockRunStatus.RUNNING,
        ]:
            block_runs_to_cancel.append(b)
        if b.status == BlockRun.BlockRunStatus.RUNNING:
            running_blocks.append(b)
    cancelled_block_run_ids = [b.id for b in block_runs_to_cancel]
    BlockRun.batch_update_status(
        cancelled_block_run_ids,
        BlockRun.BlockRunStatus.CANCELLED,
    )

    job_manager = get_job_manager()
    # Kill jobs for integration streams and pipeline run
    if pipeline and (
        pipeline.type in [PipelineType.INTEGRATION, PipelineType.STREAMING]
        or pipeline.run_pipeline_in_one_process
    ):
        job_manager.kill_pipeline_run_job(pipeline_run.id)
        if pipeline.type == PipelineType.INTEGRATION:
            for stream in pipeline.streams():
                job_manager.kill_integration_stream_job(
                    pipeline_run.id, stream.get('tap_stream_id')
                )
        if pipeline_run.executor_type == ExecutorType.K8S:
            """
            TODO: Support running and cancelling pipeline runs in ECS and GCP_CLOUD_RUN executors
            """
            ExecutorFactory.get_pipeline_executor(
                pipeline,
                executor_type=pipeline_run.executor_type,
            ).cancel(pipeline_run_id=pipeline_run.id)
    else:
        for b in running_blocks:
            job_manager.kill_block_run_job(b.id)

    GenericJob.enqueue_cancel_pipeline_run(pipeline_run.id, cancelled_block_run_ids)


def kill_cancelled_runs(pipeline_run_id: int, cancelled_block_run_ids: List):
    job_manager = get_job_manager()
    if pipeline_run_id and job_manager.has_pipeline_run_job(pipeline_run_id):
        job_manager.kill_pipeline_run_job(pipeline_run_id)
    if cancelled_block_run_ids:
        for block_run_id in cancelled_block_run_ids:
            if job_manager.has_block_run_job(block_run_id):
                job_manager.kill_block_run_job(block_run_id)


def requirements_installed_after_pipeline_run_started(
    pipeline_run: PipelineRun,
    pipeline: Pipeline,
) -> bool:
    """
    Whether MageML installed the project's requirements after the run started. An edit of
    requirements.txt that was not installed, or whose install failed, restarts nothing: the
    run would start again on the old packages.
    """
    from mage_ai.data_preparation.requirements_installs import installed_at

    repo_path = pipeline.repo_path or get_repo_path()
    requirements_installed_at = installed_at(repo_path)
    if requirements_installed_at is None:
        return False

    run_started_at = pipeline_run.started_at or pipeline_run.created_at
    if not run_started_at:
        return False
    if run_started_at.tzinfo is None:
        run_started_at = pytz.UTC.localize(run_started_at)
    else:
        run_started_at = run_started_at.astimezone(pytz.UTC)

    return compare(run_started_at, requirements_installed_at.astimezone(pytz.UTC)) == -1


def restart_running_streaming_pipeline_runs_if_requirements_changed(
    pipeline_schedule: PipelineSchedule,
    pipeline: Pipeline,
) -> List[PipelineRun]:
    if PipelineType.STREAMING != pipeline.type:
        return []

    if not RESTART_STREAMING_PIPELINES_ON_REQUIREMENTS_CHANGE:
        return []

    running_pipeline_runs = PipelineRun.query.filter(
        PipelineRun.pipeline_schedule_id == pipeline_schedule.id,
        PipelineRun.status == PipelineRun.PipelineRunStatus.RUNNING,
    ).all()

    restarted_pipeline_runs = []
    for pipeline_run in running_pipeline_runs:
        if requirements_installed_after_pipeline_run_started(pipeline_run, pipeline):
            logger.info(
                'Restarting streaming pipeline run because requirements.txt was installed. '
                f'pipeline_run_id={pipeline_run.id}, '
                f'pipeline_schedule_id={pipeline_schedule.id}, '
                f'pipeline_uuid={pipeline.uuid}',
            )
            stop_pipeline_run(pipeline_run, pipeline)
            restarted_pipeline_runs.append(pipeline_run)

    return restarted_pipeline_runs


def build_restarted_streaming_pipeline_run_payload(
    pipeline_schedule: PipelineSchedule,
    pipeline_run: PipelineRun,
) -> Dict:
    variables = merge_dict(pipeline_schedule.variables or {}, pipeline_run.variables or {})
    variables.pop('execution_partition', None)

    payload = dict(
        execution_date=pipeline_schedule.current_execution_date(),
        event_variables=pipeline_run.event_variables,
        pipeline_schedule_id=pipeline_schedule.id,
        pipeline_uuid=pipeline_schedule.pipeline_uuid,
        variables=variables,
    )
    if ScheduleType.API == pipeline_schedule.schedule_type:
        payload['execution_date'] = utc_now()

    return payload


def check_sla():
    repo_pipelines = set(
        Pipeline.get_all_pipelines_all_projects(
            get_repo_path(),
            disable_pipelines_folder_creation=True,
        )
    )
    pipeline_schedules_results = PipelineSchedule.active_schedules(pipeline_uuids=repo_pipelines)
    pipeline_schedules_mapping = index_by(lambda x: x.id, pipeline_schedules_results)

    pipeline_schedules = set([s.id for s in pipeline_schedules_results])

    pipeline_runs = PipelineRun.in_progress_runs(pipeline_schedules)

    if pipeline_runs:
        current_time = datetime.now(tz=pytz.UTC)

        # TODO: combine all SLA alerts in one notification
        for pipeline_run in pipeline_runs:
            try:
                _check_run_sla(pipeline_run, pipeline_schedules_mapping, current_time)
            except Exception:
                # One trigger's sla of '10m' (TypeError) stopped the check of every run and
                # ended the scheduler pass (L-254).
                logger.exception(f'The SLA of pipeline run {pipeline_run.id} is not checked.')


def _check_run_sla(pipeline_run, pipeline_schedules_mapping, current_time) -> None:
    """One run's SLA: an alert, once, when it has passed."""
    pipeline_schedule = pipeline_schedules_mapping.get(pipeline_run.pipeline_schedule_id)
    if not pipeline_schedule:
        return

    sla = pipeline_schedule.sla
    if not sla:
        return
    start_date = (
        pipeline_run.execution_date
        if pipeline_run.execution_date is not None
        else pipeline_run.created_at
    )
    if compare(start_date + timedelta(seconds=sla), current_time) == -1:
        # passed SLA for pipeline_run
        pipeline = pipeline_schedule.pipeline
        notification_sender = NotificationSender(
            NotificationConfig.load(
                config=merge_dict(
                    pipeline.repo_config.notification_config,
                    pipeline.notification_config,
                ),
            ),
        )
        notification_sender.send_pipeline_run_sla_passed_message(
            pipeline,
            pipeline_run,
        )

        pipeline_run.update(passed_sla=True)


_datasets_checked_at = None


def check_datasets():
    """Every datasets.CHECK_EVERY_SECONDS: notifications for datasets that went stale or
    are fresh again (data_preparation/datasets.py)."""
    global _datasets_checked_at
    from mage_ai.data_preparation import datasets

    now = time.monotonic()
    if _datasets_checked_at is not None and \
            now - _datasets_checked_at < datasets.CHECK_EVERY_SECONDS:
        return
    _datasets_checked_at = now
    try:
        datasets.watch_freshness(get_repo_path(), datasets.notify_change)
    except Exception as error:
        logger.warning(f'Checking the datasets\' freshness failed: {error}')


_reports_checked_at = None


def _render_reports_after(pipeline_run) -> None:
    """The reports that wait on this pipeline's completed runs (mage_ai/apps/reports.py)."""
    try:
        from mage_ai.apps import reports

        reports.on_pipeline_completed(get_repo_path(), pipeline_run)
    except Exception as error:
        logger.warning(f'Starting the reports after run {pipeline_run.id} failed: {error}')


def _clean_after_success(pipeline, pipeline_run) -> None:
    """Removes the outputs of a completed run of a pipeline with clean_after_success, as mage
    run does. Batch pipelines only: a sync's folder has more than outputs."""
    if not pipeline.clean_after_success or pipeline.type != PipelineType.PYTHON:
        return
    try:
        removed = pipeline.variable_manager.clean_run_outputs(
            pipeline.uuid, list(pipeline.blocks_by_uuid), pipeline_run.execution_partition)
        logger.info(f'Removed the outputs of run {pipeline_run.id} ({len(removed)} folders): '
                    f'pipeline {pipeline.uuid} has clean_after_success.')
    except Exception as error:
        logger.warning(f'Removing the outputs of run {pipeline_run.id} failed: {error}')


def check_reports():
    """Every minute: starts the scheduled reports that are due (mage_ai/apps/reports.py)."""
    global _reports_checked_at
    from mage_ai.apps import reports

    now = time.monotonic()
    if _reports_checked_at is not None and now - _reports_checked_at < 60:
        return
    _reports_checked_at = now
    try:
        reports.check(get_repo_path())
    except Exception as error:
        logger.warning(f'Checking the scheduled reports failed: {error}')


# (pipeline, error) pairs already logged by load_concurrency_config, this process.
_CONCURRENCY_ERRORS_LOGGED = set()


def load_concurrency_config(pipeline) -> Optional[ConcurrencyConfig]:
    """
    The pipeline's concurrency_config, or None when a value cannot be read: logged once per
    pipeline and error, naming both (L-268).
    """
    try:
        return ConcurrencyConfig.load(config=pipeline.concurrency_config)
    except ValueError as error:
        key = (pipeline.uuid, str(error))
        if key not in _CONCURRENCY_ERRORS_LOGGED:
            _CONCURRENCY_ERRORS_LOGGED.add(key)
            logger.error(
                f'Pipeline {pipeline.uuid!r}: concurrency_config {error} Its triggers start '
                'no run until it is fixed.'
            )
        return None


def pipeline_run_limit(pipeline, concurrency_config: ConcurrencyConfig) -> Optional[int]:
    """
    How many runs of the pipeline go at once, across its triggers (None: no limit). A data
    integration pipeline runs one at a time, whatever its concurrency config says: its runs
    share the source's batch files and bookmarks, and two runs of 200,000 rows started together
    left 1,999 rows in neither, both completed. A run past the limit waits, or is cancelled
    with on_pipeline_run_limit_reached: skip.
    """
    limit = concurrency_config.pipeline_run_limit_all_triggers
    if getattr(pipeline, 'type', None) == PipelineType.INTEGRATION:
        return 1 if limit is None else min(int(limit), 1)
    return limit


# A run whose start met a database error (a lock on SQLite, a dropped connection) is
# started again on the next passes, at most this many in a row; then it fails (L-225).
START_DATABASE_ERRORS = 10
# Database errors in a row at the start of each run, by run id (this scheduler process).
START_FAILURES: Dict[int, int] = {}


def schedule_all():
    """One pass of the scheduler, reading each pipeline and the project config once
    (read_cache.py)."""
    from mage_ai.shared import read_cache

    with read_cache.one_pass():
        return _schedule_all()


def _loaded_pipelines(uuids) -> List[Pipeline]:
    """
    Each pipeline loaded on its own: one deleted during the pass (its files gone between the
    listing and the read) or one with a broken metadata.yaml is left out, and the others are
    still queued. Loaded together, one stopped the partitions of every pipeline that pass.
    """
    pipelines = []
    for uuid in uuids:
        try:
            pipeline = Pipeline.get(uuid, check_if_exists=True)
        except Exception as error:
            if os.path.exists(os.path.join(get_repo_path(), PIPELINES_FOLDER, uuid)):
                logger.warning(f'Pipeline {uuid} is left out of this pass: {error}')
            continue
        if pipeline is not None:
            pipelines.append(pipeline)
    return pipelines


@dataclass(frozen=True)
class _ScheduleKey:
    """What the pass reads of a schedule before its turn (gen_pipeline_with_schedules_*)."""

    id: int
    pipeline_uuid: str
    repo_path: Optional[str]


def _schedule_all():
    """
    This method manages the scheduling and execution of pipeline runs based on specified
    concurrency and pipeline scheduling rules.

    1. Check whether any new pipeline runs need to be scheduled.
    2. Group active pipeline runs by pipeline.
    3. Run git sync if "sync_on_pipeline_run" is enabled.
    4. For each pipeline, check whether or not any pipeline runs need to be scheduled for
       the active pipeline schedules by performing the following steps:
        1. Loop over pipeline schedules and acquire locks.
        2. Determine whether to schedule pipeline runs based on pipeline schedule trigger interval.
        3. Enforce per trigger pipeline run limit and create or cancel pipeline runs.
        4. Start pipeline runs and handle per pipeline pipeline run limit.
    5. In active pipeline runs, check whether any block runs need to be scheduled.

    The current limit checks can potentially run into race conditions with api or event triggered
    schedules, so that needs to be addressed at some point.
    """
    db_connection.session.expire_all()
    repo_config = get_repo_config()
    repo_pipelines = set(
        Pipeline.get_all_pipelines_all_projects(
            get_repo_path(),
            disable_pipelines_folder_creation=True,
        )
    )

    # Partitions that run when they close, or when their upstream partitions are done
    # (partition_schedule.py).
    try:
        from mage_ai.orchestration import partition_schedule

        partition_schedule.tick(_loaded_pipelines(repo_pipelines))
    except Exception as error:
        logger.warning(f'Queuing partitions failed: {error}')

    # Sync schedules from yaml file to DB
    try:
        sync_schedules(list(repo_pipelines))
    except Exception:
        logger.exception('Failed to sync schedules')

    active_pipeline_schedules = list(
        PipelineSchedule.active_schedules(
            pipeline_uuids=repo_pipelines,
        )
    )

    backfills = Backfill.filter(pipeline_schedule_ids=[ps.id for ps in active_pipeline_schedules])

    backfills_by_pipeline_schedule_id = index_by(
        lambda backfill: backfill.pipeline_schedule_id,
        backfills,
    )

    active_pipeline_schedule_ids_with_landing_time_enabled = set()
    for pipeline_schedule in active_pipeline_schedules:
        if pipeline_schedule.landing_time_enabled():
            active_pipeline_schedule_ids_with_landing_time_enabled.add(pipeline_schedule.id)

    previous_pipeline_run_by_pipeline_schedule_id = {}
    if len(active_pipeline_schedule_ids_with_landing_time_enabled) >= 1:
        row_number_column = (
            func.row_number()
            .over(
                order_by=desc(PipelineRun.execution_date),
                partition_by=PipelineRun.pipeline_schedule_id,
            )
            .label('row_number')
        )

        query = PipelineRun.query.filter(
            PipelineRun.pipeline_schedule_id.in_(
                active_pipeline_schedule_ids_with_landing_time_enabled,
            ),
            PipelineRun.status == PipelineRun.PipelineRunStatus.COMPLETED,
        )
        subquery = query.add_columns(row_number_column).subquery()
        query = PipelineRun.query.join(
            subquery,
            PipelineRun.id == subquery.c.id,
        ).filter(subquery.c.row_number == 1)
        for pr in query.all():
            previous_pipeline_run_by_pipeline_schedule_id[pr.pipeline_schedule_id] = pr

    git_sync_result = None
    sync_config = get_sync_config()

    active_pipeline_uuids = list(set([s.pipeline_uuid for s in active_pipeline_schedules]))
    pipeline_runs_by_pipeline = PipelineRun.active_runs_for_pipelines_grouped(
        active_pipeline_uuids
    )

    if project_platform_activated():
        gen_pipeline_with_schedules = gen_pipeline_with_schedules_project_platform
    else:
        gen_pipeline_with_schedules = gen_pipeline_with_schedules_single_project

    # Every commit expires every object in the session, and the pass held all its active
    # schedules: 1,000 due triggers made 8,000 commits expire 1,000 schedules each, 10
    # million expirations and 20 of the pass's 51 s. The pass keeps what the generators read
    # and lets the objects go (the session holds them weakly); each schedule is got again
    # when its turn comes, the same object if something else still holds it.
    schedule_keys = [
        _ScheduleKey(schedule.id, schedule.pipeline_uuid, schedule.repo_path)
        for schedule in active_pipeline_schedules
    ]
    del active_pipeline_schedules

    for pipeline_uuid, pipeline, active_schedules in gen_pipeline_with_schedules(
        schedule_keys,
        repo_config=repo_config,
    ):
        concurrency_config = load_concurrency_config(pipeline)
        if concurrency_config is None:
            continue
        pipeline_runs_to_start = []
        pipeline_runs_excluded_by_limit = []
        restarted_streaming_pipeline_run_for_pipeline = False
        for pipeline_schedule in active_schedules:
            lock_key = f'pipeline_schedule_{pipeline_schedule.id}'
            if not lock.try_acquire_lock(lock_key, timeout=30):
                continue
            pipeline_schedule = db_connection.session.get(PipelineSchedule, pipeline_schedule.id)
            if pipeline_schedule is None:
                # Deleted since the pass listed it.
                lock.release_lock(lock_key)
                continue

            try:
                # Inside the trigger's own try: settings that do not load (a misspelled
                # setting, a value of the wrong kind) fail this trigger, logged by name, and
                # the pass goes on with the others. Read before it, they stopped every pass
                # (L-246).
                trigger_pipeline_run_limit = pipeline_schedule.get_settings().pipeline_run_limit
                if trigger_pipeline_run_limit is None:
                    trigger_pipeline_run_limit = concurrency_config.pipeline_run_limit
                if trigger_pipeline_run_limit is not None:
                    trigger_pipeline_run_limit = int(trigger_pipeline_run_limit)

                previous_runtimes = []
                if pipeline_schedule.id in active_pipeline_schedule_ids_with_landing_time_enabled:
                    previous_pipeline_run = previous_pipeline_run_by_pipeline_schedule_id.get(
                        pipeline_schedule.id,
                    )
                    if previous_pipeline_run:
                        previous_runtimes = pipeline_schedule.runtime_history(
                            pipeline_run=previous_pipeline_run,
                        )

                restarted_streaming_pipeline_runs = (
                    restart_running_streaming_pipeline_runs_if_requirements_changed(
                        pipeline_schedule,
                        pipeline,
                    )
                )
                restarted_streaming_pipeline_run_for_pipeline = (
                    restarted_streaming_pipeline_run_for_pipeline
                    or len(restarted_streaming_pipeline_runs) >= 1
                )

                # Decide whether to schedule any pipeline runs
                should_schedule = (
                    len(restarted_streaming_pipeline_runs) >= 1
                    or pipeline_schedule.should_schedule(
                        previous_runtimes=previous_runtimes,
                        pipeline=pipeline,
                        repo_config=repo_config,
                    )
                )
                initial_pipeline_runs = pipeline_schedule.initial_pipeline_runs

                if not should_schedule and not initial_pipeline_runs:
                    lock.release_lock(lock_key)
                    continue

                running_pipeline_run_count = pipeline_schedule.running_pipeline_run_count

                if (
                    should_schedule
                    and pipeline_schedule.id not in backfills_by_pipeline_schedule_id
                ):
                    # Perform git sync if "sync_on_pipeline_run" is enabled and no other git sync
                    # has been run for this scheduler loop.
                    if not git_sync_result and sync_config and sync_config.sync_on_pipeline_run:
                        git_sync_result = run_git_sync(lock=lock, sync_config=sync_config)

                    if restarted_streaming_pipeline_runs:
                        payloads = [
                            build_restarted_streaming_pipeline_run_payload(
                                pipeline_schedule,
                                pipeline_run,
                            )
                            for pipeline_run in restarted_streaming_pipeline_runs
                        ]
                    else:
                        payloads = [
                            dict(
                                execution_date=pipeline_schedule.current_execution_date(),
                                pipeline_schedule_id=pipeline_schedule.id,
                                pipeline_uuid=pipeline_uuid,
                                variables=pipeline_schedule.variables,
                            )
                        ]

                    if len(previous_runtimes) >= 1:
                        for payload in payloads:
                            payload['metrics'] = dict(previous_runtimes=previous_runtimes)

                    if pipeline_schedule.get_settings().skip_if_previous_running and (
                        initial_pipeline_runs or running_pipeline_run_count > 0
                    ):
                        # Cancel the pipeline run if previous pipeline runs haven't completed and
                        # skip_if_previous_running is enabled
                        from mage_ai.orchestration.triggers.utils import (
                            create_and_cancel_pipeline_run,
                        )

                        for payload in payloads:
                            pipeline_run = create_and_cancel_pipeline_run(
                                pipeline,
                                pipeline_schedule,
                                payload,
                                message=(
                                    'Previous pipeline run is still running... skipping this run'
                                ),
                                claim=not restarted_streaming_pipeline_runs,
                            )
                    else:
                        for payload in payloads:
                            payload['create_block_runs'] = False
                            pipeline_run = PipelineRun.create(
                                prevent_duplicates=not restarted_streaming_pipeline_runs,
                                **payload,
                            )
                            if pipeline_run:
                                # Log Git sync status for new pipeline runs if a git sync
                                # result exists.
                                if git_sync_result:
                                    pipeline_scheduler = PipelineScheduler(pipeline_run)
                                    log_git_sync(
                                        git_sync_result,
                                        pipeline_scheduler.logger,
                                        pipeline_scheduler.build_tags(),
                                    )
                                initial_pipeline_runs.append(pipeline_run)

                # Enforce pipeline concurrency limit
                pipeline_run_quota = None
                if trigger_pipeline_run_limit is not None:
                    pipeline_run_quota = trigger_pipeline_run_limit - running_pipeline_run_count

                if pipeline_run_quota is None:
                    pipeline_run_quota = len(initial_pipeline_runs)

                if pipeline_run_quota > 0:
                    initial_pipeline_runs.sort(key=lambda x: x.execution_date)
                    pipeline_runs_to_start.extend(initial_pipeline_runs[:pipeline_run_quota])
                    pipeline_runs_excluded_by_limit.extend(
                        initial_pipeline_runs[pipeline_run_quota:]
                    )
            except Exception:
                # One trigger that fails, such as one saved with an invalid cron, stopped the
                # whole pass: no other trigger ran (upstream #5769).
                logger.exception(
                    f'Failed to schedule trigger {pipeline_schedule.id} '
                    f'({pipeline_schedule.name}) of pipeline {pipeline_uuid}; '
                    'the other triggers continue.',
                )
            finally:
                lock.release_lock(lock_key)

        run_limit = pipeline_run_limit(pipeline, concurrency_config)
        if restarted_streaming_pipeline_run_for_pipeline:
            pipeline_runs_by_pipeline[pipeline_uuid] = PipelineRun.active_runs_for_pipelines([
                pipeline_uuid,
            ])
        if run_limit is not None:
            pipeline_quota = run_limit - len(
                pipeline_runs_by_pipeline.get(pipeline_uuid, [])
            )
        else:
            pipeline_quota = None

        quota_filtered_runs = pipeline_runs_to_start
        if pipeline_quota is not None:
            pipeline_quota = pipeline_quota if pipeline_quota > 0 else 0
            pipeline_runs_to_start.sort(key=lambda x: x.execution_date)
            quota_filtered_runs = pipeline_runs_to_start[:pipeline_quota]
            pipeline_runs_excluded_by_limit.extend(pipeline_runs_to_start[pipeline_quota:])

        for r in quota_filtered_runs:
            # Read before start(): its commit expires the run, and reading the id after it
            # loaded the run again, a SELECT for every run started.
            run_id = r.id
            try:
                PipelineScheduler(r).start()
                START_FAILURES.pop(run_id, None)
            except Exception as error:
                if unreachable(error):
                    # A locked database (SQLite) or a dropped connection: the run never ran,
                    # and failing it lost its load (L-225). It starts on a later pass. With
                    # mysql-connector-python a dropped connection is a DatabaseError, which
                    # failed the run (L-291): patience.unreachable decides, as for block runs.
                    tries = START_FAILURES.get(run_id, 0) + 1
                    START_FAILURES[run_id] = tries
                    if tries < START_DATABASE_ERRORS:
                        logger.warning(
                            f'{r} could not start ({tries} of {START_DATABASE_ERRORS} tries): '
                            f'{type(error).__name__}: {error}. It starts on a later pass.'
                        )
                        db_connection.session.rollback()
                        continue
                START_FAILURES.pop(run_id, None)
                logger.exception(f'Failed to start {r}')
                traceback.print_exc()
                # Why, on the run: a run that could not start has no logs to tell (a full
                # disk could not take its log folder, I-938).
                message = f'The run did not start: {type(error).__name__}: {error}'
                r.update(
                    metrics=dict(r.metrics or {}, error=dict(error=message, message=message)),
                    status=PipelineRun.PipelineRunStatus.FAILED,
                )
                continue

        # If on_pipeline_run_limit_reached is set as SKIP, cancel the pipeline runs that
        # were not scheduled due to pipeline run limits.
        if concurrency_config.on_pipeline_run_limit_reached == OnLimitReached.SKIP:
            for r in pipeline_runs_excluded_by_limit:
                pipeline_scheduler = PipelineScheduler(r)
                pipeline_scheduler.logger.warning(
                    'Pipeline run limit reached... skipping this run',
                    **pipeline_scheduler.build_tags(),
                )
                r.update(status=PipelineRun.PipelineRunStatus.CANCELLED)

    # Schedule active pipeline runs. By id, for the reason the schedules above are: holding
    # every active run with its block runs, each commit expired them all, and the pass's
    # cost grew with the square of its runs. Each run is got again (and refreshed) in turn.
    del pipeline_runs_by_pipeline
    active_pipeline_run_ids = [
        run.id for run in PipelineRun.active_runs_for_pipelines(pipeline_uuids=repo_pipelines)
    ]
    logger.info(f'Active pipeline runs: {active_pipeline_run_ids}')

    for run_id in active_pipeline_run_ids:
        r = db_connection.session.get(PipelineRun, run_id)
        if r is None:
            continue
        if verification_mode(r):
            # `mage verify-fusion` runs it in its own process.
            continue
        try:
            r.refresh()
            PipelineScheduler(r).schedule()
        except Exception:
            logger.exception(f'Failed to schedule {r}')
            traceback.print_exc()
            continue

    try:
        schedule_generic_jobs()
    except Exception as e:
        logger.exception(f'Failed to schedule generic jobs {e}')
        traceback.print_exc()

    job_manager = get_job_manager()
    if job_manager is None:
        logger.info('Job manager is None.')
    else:
        job_manager.clean_up_jobs()


def gen_pipeline_with_schedules_single_project(
    active_pipeline_schedules: List[PipelineSchedule],
    repo_config=None,
) -> Generator[Tuple[str, Pipeline, List[PipelineSchedule]], None, None]:
    """
    Generate pipelines with associated schedules for a single project.

    Args:
        active_pipeline_schedules (List[PipelineSchedule]): A list of active pipeline schedules.

    Yields:
        Tuple[str, Pipeline, List[PipelineSchedule]]: A tuple containing:
            - The UUID of the pipeline.
            - The pipeline object.
            - A list of active schedules associated with the pipeline.
    """
    # Avoid calling get_repo_config repeatedly in Pipeline init method.
    repo_config = repo_config or get_repo_config()
    pipeline_schedules_by_pipeline = collections.defaultdict(list)
    for schedule in active_pipeline_schedules:
        pipeline_schedules_by_pipeline[schedule.pipeline_uuid].append(schedule)

    # Iterate through pipeline schedules by pipeline to handle pipeline run limits for
    # each pipeline.
    for pipeline_uuid, active_schedules in pipeline_schedules_by_pipeline.items():
        try:
            pipeline = Pipeline.get(
                pipeline_uuid,
                repo_path=get_repo_path(),
                repo_config=repo_config,
            )
        except Exception as e:
            print(f'Error fetching pipeline {pipeline_uuid}: {e}')
            traceback.print_exc()
            continue
        yield pipeline_uuid, pipeline, active_schedules


def gen_pipeline_with_schedules_project_platform(
    active_pipeline_schedules: List[PipelineSchedule],
    repo_config=None,
) -> Generator[Tuple[str, Pipeline, List[PipelineSchedule]], None, None]:
    """
    Generate pipelines with associated schedules for project platform.

    Args:
        active_pipeline_schedules (List[PipelineSchedule]): All active pipeline schedules.

    Yields:
        Tuple[str, Pipeline, List[PipelineSchedule]]: A tuple containing:
            - The UUID of the pipeline.
            - The pipeline object.
            - A list of active schedules associated with the pipeline.
    """
    pipeline_schedules_by_pipeline_by_repo_path = collections.defaultdict(list)
    for schedule in active_pipeline_schedules:
        repo_path = schedule.repo_path if schedule.repo_path else None

        if repo_path not in pipeline_schedules_by_pipeline_by_repo_path:
            pipeline_schedules_by_pipeline_by_repo_path[repo_path] = {}

        if schedule.pipeline_uuid not in pipeline_schedules_by_pipeline_by_repo_path[repo_path]:
            pipeline_schedules_by_pipeline_by_repo_path[repo_path][schedule.pipeline_uuid] = []

        pipeline_schedules_by_pipeline_by_repo_path[repo_path][schedule.pipeline_uuid].append(
            schedule,
        )

    """
    {
      "/home/src/repo/default_platform2/project1": "/home/src/repo/default_platform2/project1",
      "/home/src/repo/default_platform2/project2": "/home/src/repo/default_platform2/project2"
    }
    """
    pipeline_schedule_repo_paths_to_repo_path_mapping = (
        repo_path_from_database_query_to_project_repo_path('pipeline_schedules')
    )

    # Iterate through pipeline schedules by pipeline to handle pipeline run limits for
    # each pipeline.
    """
    {
      '/home/src/repo/default_platform2/project1': {
        'test1': [
          <mage_ai.orchestration.db.models.schedules.PipelineSchedule object at 0xffff85a0ef80>,
        ],
      },
      '/home/src/repo/default_platform2/project2': {
        'test2_pipeline': [
          <mage_ai.orchestration.db.models.schedules.PipelineSchedule object at 0xffff85a0f190>,
        ],
      },
    }
    """
    for pair in pipeline_schedules_by_pipeline_by_repo_path.items():
        repo_path, pipeline_schedules_by_pipeline = pair
        for pipeline_uuid, active_schedules in pipeline_schedules_by_pipeline.items():
            try:
                pipeline = get_pipeline_from_platform(
                    pipeline_uuid,
                    repo_path=repo_path,
                    mapping=pipeline_schedule_repo_paths_to_repo_path_mapping,
                )
            except Exception as e:
                print(f'Error fetching pipeline {pipeline_uuid}: {e}')
                traceback.print_exc()
                continue
            yield pipeline_uuid, pipeline, active_schedules


def schedule_with_event(event: Dict = None):
    """
    This method manages the scheduling and execution of pipeline runs for event triggered
    schedules. The logic is relatively similar to the `schedule_all()` method.

    1. Evaluate event matchers and get active pipeline schedules for each matched event matcher.
    2. Group matched pipeline schedules by pipeline.
    3. Create a new pipeline run for each matched pipeline schedule.

    Args:
        event (Dict): the trigger event
    """
    if event is None:
        event = dict()
    logger.info(f'Schedule with event {event}')
    all_event_matchers = EventMatcher.active_event_matchers()

    matched_pipeline_schedules = {}
    for e in all_event_matchers:
        if e.match(event):
            logger.info(f'Event matched with {e}')
            for pipeline_schedule in e.active_pipeline_schedules():
                matched_pipeline_schedules[pipeline_schedule.id] = pipeline_schedule
        else:
            logger.info(f'Event not matched with {e}')

    if len(matched_pipeline_schedules) > 0:
        from mage_ai.orchestration.triggers.utils import (
            create_and_cancel_pipeline_run,
            create_and_start_pipeline_run,
        )

        for p in matched_pipeline_schedules.values():
            # Each trigger on its own: one whose pipeline is gone stopped the runs of the
            # triggers after it (L-266).
            try:
                payload = dict(
                    execution_date=datetime.now(tz=pytz.UTC),
                    pipeline_schedule_id=p.id,
                    pipeline_uuid=p.pipeline_uuid,
                    variables=merge_dict(p.variables or dict(), dict(event=event)),
                )
                # As the API trigger and the scheduler do: an event trigger started a run
                # beside one still running (L-267). The skipped event is a cancelled run.
                if p.get_settings().skip_if_previous_running and (
                    p.running_pipeline_run_count > 0 or p.initial_pipeline_runs
                ):
                    create_and_cancel_pipeline_run(
                        p.pipeline,
                        p,
                        payload,
                        message='Skipped: the previous run of this trigger is still running.',
                    )
                    continue
                create_and_start_pipeline_run(
                    p.pipeline,
                    p,
                    payload,
                    should_schedule=False,
                )
            except Exception:
                logger.exception(
                    f'Trigger {p.name} of {p.pipeline_uuid} started no run for the event.')


def _pause_unreadable_triggers(pipeline_uuid: str, unreadable: List) -> None:
    """
    A trigger whose entry in triggers.yaml cannot be read is paused: it ran on with what
    the database last had, so a trigger turned off with a typo (status: disabled) kept
    running, and nothing said why (L-258). Fixing the entry makes it active again.
    """
    for name, message in unreadable:
        paused = ''
        if name:
            # Every row of the name: earlier versions made one per duplicate (L-252).
            for schedule in PipelineSchedule.repo_query.filter(
                PipelineSchedule.pipeline_uuid == pipeline_uuid,
                PipelineSchedule.name == name,
            ).all():
                if schedule.status == ScheduleStatus.ACTIVE:
                    schedule.update(status=ScheduleStatus.INACTIVE)
                    paused = ' The trigger is paused until its entry is fixed.'
        logger.error(f'{message} It is not synced from triggers.yaml.{paused}')


def _code_triggers(pipeline_uuid: str):
    return PipelineSchedule.repo_query.filter(
        PipelineSchedule.pipeline_uuid == pipeline_uuid,
        PipelineSchedule.in_code.is_(True),
    )


# How often a triggers.yaml that cannot be read is logged again while it stays so.
UNREADABLE_FILE_LOG_SECONDS = 600
# By pipeline: the error last logged for its triggers.yaml and when (time.monotonic).
_UNREADABLE_FILES_LOGGED: Dict[str, tuple] = {}


def _report_unreadable_file(pipeline_uuid: str, error: Optional[str]) -> None:
    """
    A triggers.yaml that cannot be read at all (a YAML syntax error, a merge marker) is
    logged, on each change and then every UNREADABLE_FILE_LOG_SECONDS while it stays so,
    and the triggers are left as the database has them: the last ones that were read.
    Pausing them stopped every schedule of the pipeline for one bad character, the kind of
    failure L-246 was.
    """
    if not error:
        _UNREADABLE_FILES_LOGGED.pop(pipeline_uuid, None)
        return
    logged = _UNREADABLE_FILES_LOGGED.get(pipeline_uuid)
    now = time.monotonic()
    if logged and logged[0] == error and now - logged[1] < UNREADABLE_FILE_LOG_SECONDS:
        return
    _UNREADABLE_FILES_LOGGED[pipeline_uuid] = (error, now)
    logger.error(
        f'The triggers.yaml of pipeline {pipeline_uuid!r} cannot be read: {error}. Its '
        'triggers stay as they were last read until the file is fixed.'
    )


def _pause_removed_triggers(pipeline_uuid: str, present) -> None:
    """
    A trigger read from triggers.yaml whose entry is gone (removed, renamed, or left out of
    this instance by its envs) stayed active and kept running (L-255). It is paused and
    becomes a trigger of the UI only: re-enabled there it stays, and an entry of its name
    in the file makes it a trigger of the file again.
    """
    query = _code_triggers(pipeline_uuid)
    if present:
        query = query.filter(PipelineSchedule.name.notin_(present))
    for schedule in query.all():
        was = schedule.status
        schedule.update(status=ScheduleStatus.INACTIVE, in_code=False)
        if was == ScheduleStatus.ACTIVE:
            logger.warning(
                f'Trigger {schedule.name!r} of pipeline {pipeline_uuid!r} is no longer in '
                'triggers.yaml for this instance: it is paused. Delete it in the UI to '
                'remove it, or add it to the file again.'
            )


def sync_schedules(pipeline_uuids: List[str]):
    trigger_configs = []
    read = []

    # Sync schedule configs from triggers.yaml to DB
    for pipeline_uuid in pipeline_uuids:
        pipeline_triggers, from_cache = get_triggers_by_pipeline_with_cache(pipeline_uuid)
        logger.debug(
            f'Sync pipeline trigger configs for {pipeline_uuid}: {pipeline_triggers}.'
            f'From cache: {from_cache}'
        )
        file_error = trigger_file_error(pipeline_uuid)
        _report_unreadable_file(pipeline_uuid, file_error)
        if from_cache or file_error:
            # Cached: no updates need to be made to the database. Unreadable: the
            # database keeps the triggers last read.
            continue
        read.append(pipeline_uuid)
        unreadable = trigger_file_problems(pipeline_uuid)
        here = [t for t in pipeline_triggers if not t.envs or get_env() in t.envs]
        # Two entries of one name each became a trigger, both active (L-252): which one
        # the file means is not known, so neither runs.
        names = [t.name for t in here]
        duplicated = sorted({name for name in names if names.count(name) > 1})
        for name in duplicated:
            unreadable.append((name, f'Trigger {name!r} of pipeline {pipeline_uuid!r} is '
                                     f'defined {names.count(name)} times in triggers.yaml.'))
        for pipeline_trigger in here:
            if pipeline_trigger.name in duplicated:
                continue
            # One the database would refuse failed the whole batch, every pipeline's
            # triggers with it (L-249): it is left out, and named.
            try:
                check_trigger(pipeline_trigger)
            except TriggerError as error:
                unreadable.append((pipeline_trigger.name, str(error)))
                continue

            trigger_configs.append(pipeline_trigger)
        _pause_unreadable_triggers(pipeline_uuid, unreadable)
        _pause_removed_triggers(
            pipeline_uuid,
            {t.name for t in here} | {name for name, _ in unreadable if name},
        )

    try:
        PipelineSchedule.create_or_update_batch(trigger_configs)
    except Exception:
        # The files read this pass are read again next pass. Cached, they were skipped as
        # synced, and their triggers never reached the database until a file changed or
        # the scheduler restarted (L-250).
        for pipeline_uuid in read:
            triggers_cache.pop(get_triggers_file_path(pipeline_uuid), None)
        raise


def schedule_generic_jobs():
    """
    Schedule generic jobs that are in INITIAL status.

    This method schedules jobs like cancel_pipeline_run that have been enqueued
    by the server process and are waiting to be executed by the job manager.
    """
    try:
        # Get all jobs with INITIAL status across all repositories
        jobs = GenericJob.get_jobs_with_initial_status()
        job_manager = get_job_manager()

        if not jobs:
            return

        logger.info(f'Scheduling {len(jobs)} generic jobs')

        # Schedule each job with the job manager
        for job in jobs:
            try:
                if job.job_type == GenericJob.JobType.CANCEL_PIPELINE_RUN:
                    pipeline_run_id = job.payload.get('pipeline_run_id')
                    cancelled_block_run_ids = job.payload.get('cancelled_block_run_ids')
                    try:
                        kill_cancelled_runs(pipeline_run_id, cancelled_block_run_ids)
                    except Exception:
                        pass
                    # Add job to job manager for execution
                    job_manager.add_job(
                        JobType.GENERIC_JOB,
                        job.id,
                        on_pipeline_run_cancelled,
                        # args
                        job.id,
                        pipeline_run_id,
                        cancelled_block_run_ids,
                    )
                    job.mark_queued()
                    logger.info(f'Scheduled generic job {job.id} ({job.job_type})')
                else:
                    raise ValueError(f"Unknown job type: {job.job_type}")
            except Exception as e:
                error_message = f"Failed to schedule generic job: {str(e)}"
                logger.exception(f'Failed to schedule generic job {job.id}: {error_message}')
                job.mark_failed({'error': error_message})
    except Exception as e:
        logger.exception(f'Failed to schedule generic jobs: {e}')
