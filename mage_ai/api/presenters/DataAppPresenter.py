from mage_ai.api.operations import constants
from mage_ai.api.presenters.BasePresenter import BasePresenter


class DataAppPresenter(BasePresenter):
    default_attributes = [
        'datasets',
        'error',
        'framework',
        'idle_minutes',
        'installed',
        'last_used',
        'name',
        'path',
        'role',
        'sessions',
        'source',
        'started_at',
        'state',
        'title',
    ]


DataAppPresenter.register_format(
    constants.DETAIL,
    DataAppPresenter.default_attributes + ['log'],
)

DataAppPresenter.register_format(
    constants.UPDATE,
    DataAppPresenter.default_attributes + ['log'],
)
