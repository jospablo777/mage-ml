"""
Testing a destination's connection (POST /api/integration_destinations, action_type
test_connection) connects to the host its config names with the destination's code. A viewer
could do it with any config: the server connected where the request said and answered with
the error it met. It takes an editor, as a source's test does (Linux campaign, L-142).
"""
from unittest.mock import MagicMock, patch

from mage_ai.api.operations import constants
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user

RESOURCE = 'mage_ai.api.resources.IntegrationDestinationResource'


class IntegrationConnectionRolesTest(BaseApiTestCase):
    async def connect(self, user):
        pipeline = MagicMock()
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True), \
                patch(f'{RESOURCE}.IntegrationPipeline.get', return_value=pipeline):
            response = await self.build_operation(
                action=constants.CREATE, resource='integration_destinations', user=user,
                payload=dict(integration_destination=dict(
                    action_type='test_connection', pipeline_uuid='p',
                    config=dict(host='10.0.0.1', port=5432))),
            ).execute()
        return response, pipeline.test_connection.called

    async def test_a_viewer_cannot_and_an_editor_can(self):
        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        editor = create_user(roles_new=[Role.get_role('Editor')])
        response, connected = await self.connect(viewer)
        self.assertEqual((response.get('error') or {}).get('code'), 403, response)
        self.assertFalse(connected)
        response, connected = await self.connect(editor)
        self.assertIsNone(response.get('error'), response)
        self.assertTrue(connected)
