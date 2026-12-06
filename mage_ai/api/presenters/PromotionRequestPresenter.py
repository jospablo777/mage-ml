from mage_ai.api.presenters.BasePresenter import BasePresenter


class PromotionRequestPresenter(BasePresenter):
    default_attributes = [
        'environment',
        'kind',
        'name',
        'pipeline_uuid',
        'promotion',
        'target',
    ]
