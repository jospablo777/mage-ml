from mage_ai.api.oauth_scope import OauthScope
from mage_ai.api.operations import constants
from mage_ai.api.policies.BasePolicy import BasePolicy
from mage_ai.api.presenters.StoragePresenter import StoragePresenter


class StoragePolicy(BasePolicy):
    pass


# Disk use of the machine (shared caches) and the project: admins read it and clean it.
StoragePolicy.allow_actions(
    [constants.DETAIL, constants.UPDATE],
    scopes=[OauthScope.CLIENT_PRIVATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

StoragePolicy.allow_read(
    StoragePresenter.default_attributes,
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.DETAIL, constants.UPDATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

StoragePolicy.allow_write(
    ['action', 'all', 'areas', 'dry_run', 'older_than'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.UPDATE],
    condition=lambda policy: policy.has_at_least_admin_role(),
)

StoragePolicy.allow_query(
    ['all', 'older_than'],
    scopes=[OauthScope.CLIENT_PRIVATE],
    on_action=[constants.DETAIL],
    condition=lambda policy: policy.has_at_least_admin_role(),
)
