from mage_ai.api.presenters.BasePresenter import BasePresenter


class PipelineOpenapiPresenter(BasePresenter):
    default_attributes = [
        'document',
        'id',
        'pipeline_uuid',
    ]
