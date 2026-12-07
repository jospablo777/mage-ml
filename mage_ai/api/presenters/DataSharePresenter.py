from mage_ai.api.presenters.BasePresenter import BasePresenter


class DataSharePresenter(BasePresenter):
    default_attributes = [
        'name',
        'recipients',
        'result',
        'tables',
    ]
