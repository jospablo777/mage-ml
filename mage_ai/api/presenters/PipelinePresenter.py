from mage_ai.api.operations import constants
from mage_ai.api.presenters.BasePresenter import BasePresenter
from mage_ai.data_preparation.models.constants import (
    DATAFRAME_SAMPLE_COUNT_PREVIEW,
    MAX_RESULTS_FOR_BLOCK_OUTPUTS_PREVIEW,
    PipelineType,
)
from mage_ai.data_preparation.models.project import Project
from mage_ai.data_preparation.models.project.constants import FeatureUUID


class PipelinePresenter(BasePresenter):
    default_attributes = [
        'block_fusion',
        'blocks',
        'clean_after_success',
        'keep_block_outputs',
        'cache_block_output_in_memory',
        'concurrency_config',
        'created_at',
        'data_integration',
        'description',
        'env',
        'environment',
        'executor_config',
        'executor_count',
        'executor_type',
        'name',
        'notification_config',
        'partitions',
        'remote_variables_dir',
        'retry_config',
        'run_pipeline_in_one_process',
        'settings',
        'spark_config',
        'tags',
        'type',
        'updated_at',
        'uuid',
        'variable_types',
        'variables',
        'variables_dir',
        'widgets',
        'worker_merge',
    ]

    async def present(self, **kwargs):
        query = kwargs.get('query', {})
        display_format = kwargs['format']

        include_extensions = query.get('includes_extensions', [True])
        if include_extensions:
            include_extensions = include_extensions[0]

        include_schedules = query.get('include_schedules', [False])
        if include_schedules:
            include_schedules = include_schedules[0]

        if constants.DETAIL == display_format:
            include_block_pipelines = query.get('include_block_pipelines', [False])
            if include_block_pipelines:
                include_block_pipelines = include_block_pipelines[0]

            include_content = query.get('includes_content', [True])
            if include_content:
                include_content = include_content[0]

            include_outputs = query.get('includes_outputs', [True])
            if include_outputs:
                include_outputs = include_outputs[0]

            include_outputs_spark = query.get('includes_outputs_spark', [False])
            if include_outputs_spark:
                include_outputs_spark = include_outputs_spark[0]

            include_block_metadata = query.get('includes_block_metadata', [True])
            if include_block_metadata:
                include_block_metadata = include_block_metadata[0]

            max_results_for_block_outputs = query.get(
                'max_results_for_block_outputs', [MAX_RESULTS_FOR_BLOCK_OUTPUTS_PREVIEW]
            )
            if max_results_for_block_outputs:
                max_results_for_block_outputs = max_results_for_block_outputs[0]

            include_block_catalog = PipelineType.PYTHON == self.model.type and Project(
                context_data=kwargs.get('context_data'),
                repo_config=self.model.repo_config,
            ).is_feature_enabled(
                FeatureUUID.DATA_INTEGRATION_IN_BATCH_PIPELINE,
            )

            data = await self.model.to_dict_async(
                include_block_catalog=include_block_catalog,
                include_block_metadata=include_block_metadata,
                include_block_pipelines=include_block_pipelines,
                include_block_tags=True,
                include_callback_blocks=True,
                include_conditional_blocks=True,
                include_content=include_content,
                include_extensions=include_extensions,
                include_outputs=include_outputs,
                include_outputs_spark=include_outputs_spark,
                sample_count=DATAFRAME_SAMPLE_COUNT_PREVIEW,
                max_results=max_results_for_block_outputs,
                disable_block_output_previews=True,
                exclude_blank_variable_uuids=True,
            )
            from mage_ai.orchestration.fusion import DEFAULT_BLOCK_FUSION, fusion_plan

            # The stages of a run with block fusion, and what an unset block_fusion means,
            # for the pipeline settings.
            data['fusion_plan'] = fusion_plan(self.model)
            data['block_fusion_default'] = DEFAULT_BLOCK_FUSION
        elif constants.UPDATE == display_format:
            data = self.model.to_dict(include_extensions=include_extensions)
        else:
            data = self.model.to_dict()
            if self.model.history:
                data.update(history=[h.to_dict() for h in self.model.history])

        if include_schedules:
            data['schedules'] = self.model.schedules

        data['updated_at'] = self.model.updated_at
        if display_format in (constants.DETAIL, constants.LIST):
            data['last_compiled'] = _last_compiled(self.model)
            data['has_documentation'] = _has_documentation(self.model)

        return data


def _has_documentation(pipeline) -> bool:
    """Whether the pipeline has a README.md or README.qmd."""
    from mage_ai.data_preparation.models.pipelines import documentation

    try:
        return documentation.exists(pipeline)
    except Exception:
        return False


def _last_compiled(pipeline):
    """When the pipeline last compiled and whether that still holds; None for pipelines
    with nothing to compile (no Python, R or Rust blocks)."""
    from mage_ai.orchestration import compilation

    try:
        if not compilation.compiled_blocks(pipeline):
            return None
        return compilation.last_compiled(pipeline) or dict(state='never', up_to_date=False)
    except Exception:
        return None


PipelinePresenter.register_format(
    constants.LIST,
    PipelinePresenter.default_attributes
    + [
        'has_documentation',
        'last_compiled',
        'schedules',
    ],
)
