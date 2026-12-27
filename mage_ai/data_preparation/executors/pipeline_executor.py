import asyncio
from datetime import datetime
from typing import Dict, List

import pytz

from mage_ai.data_preparation.executors.block_executor import BlockExecutor
from mage_ai.data_preparation.logging.logger import DictLogger
from mage_ai.data_preparation.logging.logger_manager_factory import LoggerManagerFactory
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.shared.hash import merge_dict


class PipelineExecutor:
    def __init__(self, pipeline: Pipeline, execution_partition: str = None):
        self.pipeline = pipeline
        self.execution_partition = execution_partition
        self.logger_manager = LoggerManagerFactory.get_logger_manager(
            pipeline_uuid=self.pipeline.uuid,
            partition=self.execution_partition,
            repo_config=self.pipeline.repo_config,
        )
        self.logger = DictLogger(self.logger_manager.logger)

    def cancel(self, **kwargs):
        pass

    def execute(
        self,
        allow_blocks_to_fail: bool = False,
        analyze_outputs: bool = False,
        global_vars: Dict = None,
        pipeline_run_id: int = None,
        run_sensors: bool = True,
        run_tests: bool = True,
        update_status: bool = False,
        **kwargs,
    ) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError('Use await PipelineExecutor.execute_async() inside an event loop.')
        return asyncio.run(self.execute_async(
            allow_blocks_to_fail=allow_blocks_to_fail,
            analyze_outputs=analyze_outputs,
            global_vars=global_vars,
            pipeline_run_id=pipeline_run_id,
            run_sensors=run_sensors,
            run_tests=run_tests,
            update_status=update_status,
            **kwargs,
        ))

    async def execute_async(
        self,
        allow_blocks_to_fail: bool = False,
        analyze_outputs: bool = False,
        global_vars: Dict = None,
        pipeline_run_id: int = None,
        run_sensors: bool = True,
        run_tests: bool = True,
        update_status: bool = False,
        **kwargs,
    ) -> None:
        from contextlib import nullcontext

        from mage_ai.data_preparation.variable_manager import outputs_in_use
        from mage_ai.shared import stopping

        # A run the scheduler started is stopped by the scheduler, not with Ctrl+C.
        interrupts = stopping.on_interrupt() if pipeline_run_id is None else nullcontext()
        # The run's outputs stay while it runs: a clean of stored outputs leaves them.
        with outputs_in_use(self.pipeline.variable_manager, self.pipeline.uuid), interrupts:
            await self.__execute_async(
                allow_blocks_to_fail=allow_blocks_to_fail,
                analyze_outputs=analyze_outputs,
                global_vars=global_vars,
                pipeline_run_id=pipeline_run_id,
                run_sensors=run_sensors,
                run_tests=run_tests,
                update_status=update_status,
                **kwargs,
            )

    async def __execute_async(
        self,
        allow_blocks_to_fail: bool = False,
        analyze_outputs: bool = False,
        global_vars: Dict = None,
        pipeline_run_id: int = None,
        run_sensors: bool = True,
        run_tests: bool = True,
        update_status: bool = False,
        **kwargs,
    ) -> None:
        try:
            from mage_ai.orchestration import fusion

            if pipeline_run_id is None and fusion.stages_apply_to_cli(self.pipeline):
                # Runs outside the editor fuse chains of blocks by default, as triggers do.
                await fusion.execute_in_stages(
                    self.pipeline,
                    global_vars=global_vars,
                    run_tests=run_tests,
                    update_status=update_status,
                    execution_partition=self.execution_partition,
                    max_parallel=kwargs.get('max_parallel'),
                    record_run=bool(kwargs.get('record_run')),
                    fuse=fusion.fusion_enabled(self.pipeline),
                    retry=kwargs.get('retry', True),
                )
            elif pipeline_run_id is None:
                controlled = [
                    b.uuid for b in self.pipeline.blocks_by_uuid.values()
                    if fusion.run_controlled(b)
                ]
                if controlled:
                    print(
                        '[WARNING] mage run does not apply conditions, disabled blocks or '
                        'trigger rules to this pipeline: its dynamic, data integration or '
                        'replicated blocks, or callbacks, do not run in stages. A '
                        'trigger\'s runs apply them. Blocks with them: '
                        + ', '.join(controlled),
                    )
                await self.pipeline.execute(
                    analyze_outputs=analyze_outputs,
                    global_vars=global_vars,
                    run_sensors=run_sensors,
                    run_tests=run_tests,
                    update_status=update_status,
                    execution_partition=self.execution_partition,
                )
            else:
                pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
                if pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
                    return
                await self.__run_blocks(
                    pipeline_run,
                    allow_blocks_to_fail=allow_blocks_to_fail,
                    global_vars=global_vars,
                )
        finally:
            self.logger_manager.output_logs_to_destination()

    async def __run_blocks(
        self,
        pipeline_run: PipelineRun,
        allow_blocks_to_fail: bool = False,
        global_vars: Dict = None
    ):
        if global_vars is None:
            global_vars = dict()

        def create_block_task(
            block_run: BlockRun,
            block_run_outputs_cache: Dict[str, List],
        ) -> asyncio.Task:
            async def execute_block() -> None:
                pipeline_run.refresh()
                if pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING:
                    return
                executor_kwargs = dict(
                    pipeline=self.pipeline,
                    block_uuid=block_run.block_uuid,
                    execution_partition=self.execution_partition,
                )
                block_run_data = dict(status=BlockRun.BlockRunStatus.RUNNING)
                if not block_run.started_at or \
                        (block_run.metrics and not block_run.metrics.get('controller')):
                    block_run_data['started_at'] = datetime.now(tz=pytz.UTC)

                block_run.update(**block_run_data)

                return BlockExecutor(block_run_id=block_run.id, **executor_kwargs).execute(
                    block_run_id=block_run.id,
                    block_run_outputs_cache=block_run_outputs_cache,
                    cache_block_output_in_memory=self.pipeline.cache_block_output_in_memory,
                    global_vars=global_vars,
                    pipeline_run_id=pipeline_run.id,
                    skip_logging=True,
                )

            return asyncio.create_task(execute_block())

        block_run_outputs_cache = dict()

        while True:
            pipeline_run.refresh()
            if (
                pipeline_run.status != PipelineRun.PipelineRunStatus.RUNNING
                or pipeline_run.all_blocks_completed(allow_blocks_to_fail)
            ):
                return
            # Update the statuses of the block runs to CONDITION_FAILED or UPSTREAM_FAILED.
            pipeline_run.update_block_run_statuses(pipeline_run.initial_block_runs)
            executable_block_runs = pipeline_run.executable_block_runs(
                allow_blocks_to_fail=allow_blocks_to_fail,
            )
            if not executable_block_runs:
                return
            block_run_tasks = [
                create_block_task(b, block_run_outputs_cache=block_run_outputs_cache)
                for b in executable_block_runs]
            block_run_outputs = await asyncio.gather(
                *block_run_tasks, return_exceptions=allow_blocks_to_fail,
            )
            if self.pipeline.cache_block_output_in_memory:
                from mage_ai.data_preparation import contracts

                for idx, block_run in enumerate(executable_block_runs):
                    result = block_run_outputs[idx]
                    block = self.pipeline.get_block(block_run.block_uuid)
                    # Rows a contract dropped are gone from the stored output only.
                    if isinstance(result, dict) and not (
                        block is not None and contracts.dropped_rows(
                            block, pipeline_run.execution_partition,
                        )
                    ):
                        block_run_outputs_cache[block_run.block_uuid] = result.get('output', [])
                self.__release_read_outputs(pipeline_run, block_run_outputs_cache)
            block_run_outputs = None

    def __release_read_outputs(self, pipeline_run: PipelineRun, cache: Dict[str, List]) -> None:
        """
        Drops the outputs whose downstream blocks have all finished. Every output stayed in
        memory until the run ended.
        """
        finished = {
            BlockRun.BlockRunStatus.CANCELLED,
            BlockRun.BlockRunStatus.COMPLETED,
            BlockRun.BlockRunStatus.CONDITION_FAILED,
            BlockRun.BlockRunStatus.FAILED,
            BlockRun.BlockRunStatus.UPSTREAM_FAILED,
        }
        statuses = {br.block_uuid: br.status for br in pipeline_run.block_runs}
        for block_uuid in list(cache):
            block = self.pipeline.get_block(block_uuid)
            downstream = [b.uuid for b in (block.downstream_blocks or [])] if block else []
            if all(statuses.get(uuid) in finished for uuid in downstream):
                del cache[block_uuid]

    def build_tags(self, **kwargs):
        default_tags = dict(
            pipeline_uuid=self.pipeline.uuid,
        )
        if kwargs.get('pipeline_run_id'):
            default_tags['pipeline_run_id'] = kwargs.get('pipeline_run_id')
        return merge_dict(kwargs.get('tags', {}), default_tags)

    def _run_commands(
        self,
        global_vars: Dict = None,
        pipeline_run_id: int = None,
        **kwargs,
    ) -> List[str]:
        cmd = [
            '/app/run_app.sh',
            'mage',
            'run',
            self.pipeline.repo_config.repo_path,
            self.pipeline.uuid,
        ]
        options = [
            '--executor-type',
            'local_python',
        ]
        if self.execution_partition is not None:
            options += [
                '--execution-partition',
                f'{self.execution_partition}',
            ]
        if kwargs.get('max_parallel') is not None:
            options += ['--max-parallel', f'{kwargs["max_parallel"]}']
        if kwargs.get('retry') is False:
            options.append('--no-retry')
        if pipeline_run_id is not None:
            options += [
                '--pipeline-run-id',
                f'{pipeline_run_id}',
            ]
        return cmd + options
