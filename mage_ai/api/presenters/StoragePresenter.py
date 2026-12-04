from mage_ai.api.presenters.BasePresenter import BasePresenter


class StoragePresenter(BasePresenter):
    default_attributes = [
        'all',
        'areas',
        'id',
        'older_than',
        'result',
    ]
