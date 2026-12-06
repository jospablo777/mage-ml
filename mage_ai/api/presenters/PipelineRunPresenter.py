from mage_ai.api.operations import constants
from mage_ai.api.presenters.BasePresenter import BasePresenter


class PipelineRunPresenter(BasePresenter):
    default_attributes = [
        'backfill_id',
        'completed_at',
        'created_at',
        'event_variables',
        'execution_date',
        'executor_type',
        'id',
        'metrics',
        'passed_sla',
        'pipeline_schedule_id',
        'pipeline_uuid',
        'started_at',
        'status',
        'updated_at',
        'variables',
    ]

    async def prepare_present(self, **kwargs):
        display_format = kwargs.get('format')
        data_to_display = self.model

        if constants.LIST == display_format:
            query = kwargs.get('query', {})

            additional_attributes = [
                'block_runs',
                'block_runs_count',
                'completed_block_runs_count',
                'pipeline_schedule_name',
                'pipeline_schedule_token',
                'pipeline_schedule_type',
                'repo_path',
            ]

            include_pipeline_type = query.get('include_pipeline_type', [False])
            if include_pipeline_type:
                include_pipeline_type = include_pipeline_type[0]

            pipeline_type = query.get('pipeline_type', [None])
            if pipeline_type:
                pipeline_type = pipeline_type[0]

            include_pipeline_tags = query.get('include_pipeline_tags', [False])
            if include_pipeline_tags:
                include_pipeline_tags = include_pipeline_tags[0]

            if include_pipeline_type or pipeline_type is not None:
                additional_attributes.append('pipeline_type')

            if include_pipeline_tags:
                additional_attributes.append('pipeline_tags')

            return data_to_display.to_dict(include_attributes=additional_attributes)
        elif constants.DETAIL == display_format:
            block_runs = data_to_display.block_runs
            data = data_to_display.to_dict()
            pipeline_schedule = self.resource.pipeline_schedule

            arr = []
            for r in block_runs:
                block_run = r.to_dict()
                block_run['pipeline_schedule_id'] = pipeline_schedule.id
                block_run['pipeline_schedule_name'] = pipeline_schedule.name
                arr.append(block_run)
            arr.sort(key=lambda b: b.get('created_at'))
            data['block_runs'] = arr
            data.update(_trace_and_llm_usage(data_to_display))

            return data
        elif WITH_TRACE_AND_LLM_USAGE == display_format:
            # The run page's extras, without the detail's block runs.
            return dict(id=data_to_display.id, **_trace_and_llm_usage(data_to_display))
        elif 'with_basic_details' == display_format:
            data = data_to_display.to_dict()

            error = (data.get('metrics') or {}).get('error') \
                if isinstance(data.get('metrics'), dict) else None
            return dict(
                # Why the run failed before any block ran (it could not start, I-938): the
                # run page shows it, since such a run has no block runs or logs to tell.
                error=error.get('message') if isinstance(error, dict) else None,
                execution_date=data.get('execution_date'),
                id=data.get('id'),
                status=data.get('status'),
            )

        return data_to_display.to_dict()


WITH_TRACE_AND_LLM_USAGE = 'with_trace_and_llm_usage'


def _trace_and_llm_usage(pipeline_run) -> dict:
    """
    Where the run's trace is, when runs are traced and MAGE_TRACE_URL says (traces.py), and
    its LLM calls through the project's gateway (llm_gateway.recorded_usage); None when not.
    """
    from mage_ai import llm_gateway
    from mage_ai.orchestration import traces

    try:
        repo_path = pipeline_run.pipeline.repo_path
    except Exception:  # noqa: BLE001 - a run of a removed pipeline shows without it
        repo_path = None
    return dict(
        llm_usage=llm_gateway.recorded_usage(repo_path, pipeline_run.execution_partition)
        if repo_path else None,
        trace_url=traces.trace_url(pipeline_run),
    )


PipelineRunPresenter.register_format(
    WITH_TRACE_AND_LLM_USAGE,
    ['id', 'llm_usage', 'trace_url'],
)

PipelineRunPresenter.register_format(
    constants.LIST,
    PipelineRunPresenter.default_attributes + [
        'block_runs',
        'block_runs_count',
        'completed_block_runs_count',
        'pipeline_schedule_name',
        'pipeline_schedule_token',
        'pipeline_schedule_type',
        'pipeline_tags',
        'pipeline_type',
        'repo_path',
    ],
)

PipelineRunPresenter.register_format(
    constants.DETAIL,
    PipelineRunPresenter.default_attributes + [
        'block_runs',
        # Only a format's keys are served: without these two, the run page never got them.
        'llm_usage',
        'trace_url',
    ],
)

PipelineRunPresenter.register_formats(
    [
        f'integration_source/{constants.DETAIL}',
        'with_basic_details',
    ],
    [
        'error',
        'execution_date',
        'id',
        'status',
    ],
)
