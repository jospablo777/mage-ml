from mage_ai.api.operations import constants
from mage_ai.api.presenters.BasePresenter import BasePresenter


class DataReportPresenter(BasePresenter):
    default_attributes = [
        'after',
        'error',
        'kind',
        'latest',
        'name',
        'recipients',
        'rendering',
        'role',
        'schedule',
        'source',
        'title',
    ]


DataReportPresenter.register_format(
    constants.DETAIL,
    DataReportPresenter.default_attributes + ['renders'],
)
