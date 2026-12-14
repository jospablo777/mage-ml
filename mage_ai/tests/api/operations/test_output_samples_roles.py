"""
A data integration block's samples (POST /api/outputs): a viewer reads the stored ones; asking
for fresh ones (refresh) runs the source with the project's credentials and persist stores
them, which takes an editor who may edit the pipeline (Linux campaign, L-141).
"""
from unittest.mock import patch

import pandas as pd

from mage_ai.api.operations import constants
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user

RESOURCE = 'mage_ai.api.resources.OutputResource'


class OutputSamplesRolesTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        Role.create_default_roles()

    async def samples(self, user, **member):
        payload = dict(output=dict(dict(
            block_uuid='block1', pipeline_uuid=self.pipeline.uuid,
            streams=[dict(stream='users')],
        ), **member))
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.data_preparation.models.block.Block.is_data_integration',
                      return_value=True), \
                patch(f'{RESOURCE}.fetch_data',
                      return_value=dict(users=pd.DataFrame({'id': [1]}))) as fetched, \
                patch(f'{RESOURCE}.persist_data_for_stream') as persisted, \
                patch(f'{RESOURCE}.read_data_from_cache', return_value=[]):
            response = await self.build_operation(
                action=constants.CREATE, resource='outputs', payload=payload, user=user,
            ).execute()
        return response, fetched.called, persisted.called

    async def test_a_viewer_reads_samples_and_does_not_fetch_or_store_them(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        response, fetched, persisted = await self.samples(viewer)
        self.assertIsNone(response.get('error'), response)
        for member in (dict(refresh=True), dict(refresh=True, persist=True)):
            with self.subTest(member=member):
                response, fetched, persisted = await self.samples(viewer, **member)
                self.assertEqual((response.get('error') or {}).get('code'), 403, response)
                self.assertEqual((fetched, persisted), (False, False))

    async def test_an_editor_fetches_and_stores_them(self):
        editor = create_user(roles_new=[Role.get_role('Editor')])
        response, fetched, persisted = await self.samples(editor, refresh=True, persist=True)
        self.assertIsNone(response.get('error'), response)
        self.assertEqual((fetched, persisted), (True, True))
