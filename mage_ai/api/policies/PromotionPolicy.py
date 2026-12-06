from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.PromotionPresenter import PromotionPresenter


class PromotionPolicy(BasePolicy):
    pass


PromotionPolicy.allow_actions(
    [constants.DETAIL, constants.LIST],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

# Receiving a proposal changes nothing until someone decides.
PromotionPolicy.allow_actions(
    [constants.CREATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)

# Approving or rolling back writes another environment's code into this project.
PromotionPolicy.allow_actions(
    [constants.UPDATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

PromotionPolicy.allow_read(
    PromotionPresenter.default_attributes + ['diffs'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.CREATE, constants.DETAIL, constants.LIST, constants.UPDATE],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

PromotionPolicy.allow_write(
    ['bundle', 'note'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.CREATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)

PromotionPolicy.allow_write(
    ['comment', 'decision'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.UPDATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)
