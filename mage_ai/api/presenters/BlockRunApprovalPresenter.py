from mage_ai.api.presenters.BasePresenter import BasePresenter


class BlockRunApprovalPresenter(BasePresenter):
    default_attributes = [
        'block_uuid',
        'comment',
        'decided_at',
        'decided_by',
        'id',
        'message',
        'on_timeout',
        'pipeline_run_id',
        'pipeline_uuid',
        'requested_at',
        'status',
        'timeout_seconds',
    ]
