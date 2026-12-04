from mage_ai.api.presenters.BasePresenter import BasePresenter


class FeatureStorePresenter(BasePresenter):
    default_attributes = [
        'configured',
        'error',
        'id',
        'registry',
        'repo',
        'result',
        'services',
        'worker',
    ]
