from mage_ai.api.operations import constants
from mage_ai.api.presenters.BasePresenter import BasePresenter


class PromotionPresenter(BasePresenter):
    default_attributes = [
        'also_used_by',
        'applied_order',
        'changes',
        'comments',
        'decided_at',
        'decided_by',
        'id',
        'manifest',
        'pipeline_uuid',
        'received_at',
        'received_by',
        'rolled_back_at',
        'rolled_back_by',
        'status',
    ]


PromotionPresenter.register_format(
    constants.DETAIL,
    PromotionPresenter.default_attributes + ['diffs'],
)
