from mage_ai.api.presenters.BasePresenter import BasePresenter


class PipelineRunTimelinePresenter(BasePresenter):
    default_attributes = [
        'blocks',
        'completed_at',
        'created_at',
        'duration_seconds',
        'id',
        'idle_seconds',
        'longest_wait_block',
        'pipeline_run_id',
        'pipeline_uuid',
        'slowest_block',
        'start_wait_seconds',
        'started_at',
        'status',
        'totals',
    ]
