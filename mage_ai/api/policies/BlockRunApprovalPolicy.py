from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.BlockRunApprovalPresenter import BlockRunApprovalPresenter


class BlockRunApprovalPolicy(BasePolicy):
    pass


BlockRunApprovalPolicy.allow_actions(
    [
        constants.DETAIL,
        constants.LIST,
    ],
    scopes=[
        OauthScope.CLIENT_PRIVATE,
    ],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

# Approving lets a guarded block (a write to production, a promotion) run.
BlockRunApprovalPolicy.allow_actions(
    [
        constants.UPDATE,
    ],
    scopes=[
        OauthScope.CLIENT_PRIVATE,
    ],
    condition=lambda policy: policy.has_at_least_editor_role(),
)

BlockRunApprovalPolicy.allow_read(
    BlockRunApprovalPresenter.default_attributes,
    scopes=[
        OauthScope.CLIENT_PRIVATE,
    ],
    on_action=[
        constants.DETAIL,
        constants.LIST,
        constants.UPDATE,
    ],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

BlockRunApprovalPolicy.allow_write(
    [
        'comment',
        'decision',
    ],
    scopes=[
        OauthScope.CLIENT_PRIVATE,
    ],
    on_action=[
        constants.UPDATE,
    ],
    condition=lambda policy: policy.has_at_least_editor_role(),
)
