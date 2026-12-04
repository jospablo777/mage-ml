from typing import Dict

from jinja2 import Template

from mage_ai.data_preparation.executors.block_executor import BlockExecutor
from mage_ai.data_preparation.shared.utils import get_template_vars
from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.schedules import BlockRun
from mage_ai.services.k8s.config import K8sExecutorConfig
from mage_ai.services.k8s.constants import DEFAULT_NAMESPACE
from mage_ai.services.k8s.job_manager import JobManager as K8sJobManager
from mage_ai.settings.server import MAGE_CLUSTER_UUID
from mage_ai.shared.hash import merge_dict
from mage_ai.shared.utils import clean_name


class K8sBlockExecutor(BlockExecutor):
    RETRYABLE = False

    def __init__(self, pipeline, block_uuid: str, execution_partition: str = None, **kwargs):
        super().__init__(pipeline, block_uuid, execution_partition=execution_partition)
        self.executor_config_dict = self.pipeline.repo_config.k8s_executor_config or dict()
        if self.block.executor_config is not None:
            self.executor_config_dict = merge_dict(
                self.executor_config_dict,
                self.block.executor_config,
            )
        self.executor_config = K8sExecutorConfig.load(config=self.executor_config_dict)

    def _execute(
        self,
        block_run_id: int = None,
        global_vars: Dict = None,
        **kwargs,
    ) -> None:
        job_name_prefix = self._get_job_name_prefix(block_run_id)

        if self.executor_config.namespace:
            namespace = Template(self.executor_config.namespace).render(
                variables=lambda x: global_vars.get(x) if global_vars else None,
                **get_template_vars()
            )
        else:
            namespace = DEFAULT_NAMESPACE

        job_manager = K8sJobManager(
            job_name=f'{MAGE_CLUSTER_UUID}-{job_name_prefix}-block-{block_run_id}',
            logger=self.logger,
            logging_tags=kwargs.get('tags', dict()),
            namespace=namespace,
        )
        self._check_outputs_reach_the_next_block(job_manager)
        cmd = self._run_commands(
            block_run_id=block_run_id,
            global_vars=global_vars,
            **kwargs
        )
        job_manager.run_job(
            cmd,
            k8s_config=self.executor_config,
        )

    def _check_outputs_reach_the_next_block(self, job_manager) -> None:
        """
        The Job writes the block's outputs to the variables directory; the next block reads
        them there. Without object storage or a volume both pods mount, it failed later, at
        the next block, as a missing output (HEAVY_BLOCKS.md).
        """
        if not self.block.downstream_blocks:
            return
        variables_dir = str(self.pipeline.remote_variables_dir or self.pipeline.variables_dir)
        if '://' in variables_dir:
            return
        shared, why = job_manager.shares_path(variables_dir)
        if shared:
            return
        raise Exception(
            f'Block {self.block.uuid} runs in a Kubernetes Job, but the blocks after it could '
            f'not read its output: the variables directory {variables_dir} {why}. Set '
            'remote_variables_dir to object storage (s3://, gs://) in the project\'s '
            'metadata.yaml, or keep the variables directory on a PersistentVolumeClaim the '
            'server pod mounts (the Job mounts it too).'
        )

    @safe_db_query
    def _get_job_name_prefix(
        self,
        block_run_id,
    ):
        if not self.executor_config.job_name_prefix:
            job_name_prefix = 'data-prep'
        else:
            job_name_prefix = self.executor_config.job_name_prefix
        if not block_run_id:
            return job_name_prefix

        if '{trigger_name}' in job_name_prefix:
            block_run = BlockRun.get_by_id(block_run_id)
            trigger = block_run.pipeline_run.pipeline_schedule
            job_name_prefix = job_name_prefix.format(
                trigger_name=clean_name(trigger.name).replace('_', '-'))

        return job_name_prefix
