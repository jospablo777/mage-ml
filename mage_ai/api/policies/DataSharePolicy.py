from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.DataSharePresenter import DataSharePresenter


class DataSharePolicy(BasePolicy):
    pass


# Who reads a project's data outside MageML: admins and owners, as for users and roles. A
# token grants its recipient every table of its share.
DataSharePolicy.allow_actions(
    [constants.DETAIL, constants.LIST, constants.UPDATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

DataSharePolicy.allow_read(
    DataSharePresenter.default_attributes,
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.DETAIL, constants.LIST, constants.UPDATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

DataSharePolicy.allow_write(
    ['action', 'days', 'endpoint', 'recipient'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.UPDATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)
