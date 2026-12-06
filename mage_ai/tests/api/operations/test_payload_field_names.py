"""
A create or update whose payload has a field named like a parameter of the policy check
(action, message): the fields were passed to the check as keyword arguments, so `action`
raised a TypeError (500) for every user but the owner, on every resource that takes an
action field (I-911), and `message` replaced the refusal's message with the caller's text.
"""
from unittest.mock import patch

from mage_ai.api.operations import constants
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user

# Resources whose policies let an editor write a field named action.
RESOURCES = (
    'column_atlas_queries', 'compute_connections', 'feature_stores', 'ingestion_setups',
    'model_releases', 'pipeline_partitions', 'project_archives', 'stream_dead_letters',
    'data_apps',
)


class PayloadFieldNamesTest(BaseApiTestCase):
    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return response.get('error') or {}

    async def test_an_action_field_reaches_the_resource(self):
        Role.create_default_roles()
        editor = create_user(roles_new=[Role.get_role('Editor')])
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            for resource in RESOURCES:
                singular = resource[:-1] if not resource.endswith('ies') else \
                    resource[:-3] + 'y'
                for action, pk in ((constants.CREATE, None), (constants.UPDATE, 'nothing')):
                    for user in (editor, viewer):
                        with self.subTest(resource=resource, action=action,
                                          user=user.username):
                            error = await self.answer(
                                action=action, resource=resource, pk=pk, user=user,
                                payload={singular: {'action': 'x', 'message': 'mine'}},
                            )
                            text = str(error.get('message', '')) + str(error.get('exception'))
                            self.assertNotIn('multiple values', text)
                            self.assertNotEqual(error.get('code'), 500, error)
                            self.assertNotEqual(error.get('message'), 'mine')
