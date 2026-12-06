from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.PromotionRequestPresenter import PromotionRequestPresenter


class PromotionRequestPolicy(BasePolicy):
    pass


PromotionRequestPolicy.allow_actions(
    [constants.LIST],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

PromotionRequestPolicy.allow_actions(
    [constants.CREATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)

PromotionRequestPolicy.allow_read(
    PromotionRequestPresenter.default_attributes,
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.CREATE, constants.LIST],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

PromotionRequestPolicy.allow_write(
    ['environment', 'note', 'pipeline_uuid'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.CREATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)
