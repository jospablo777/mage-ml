from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.DataAppPresenter import DataAppPresenter


class DataAppPolicy(BasePolicy):
    pass


# Each app's own role (app.yaml) is checked by the resource on top of these.
DataAppPolicy.allow_actions(
    [constants.DETAIL, constants.LIST],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

# Stopping an app ends its readers' sessions.
DataAppPolicy.allow_actions(
    [constants.UPDATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)

DataAppPolicy.allow_read(
    DataAppPresenter.default_attributes + ['log'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.DETAIL, constants.LIST, constants.UPDATE],
    condition=lambda policy: policy.has_at_least_viewer_role(),
)

DataAppPolicy.allow_write(
    ['action'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.UPDATE],
    condition=lambda policy: policy.has_at_least_editor_role(),
)
