"""
A pipeline is read and saved by the roles that may whatever settings its metadata.yaml has:
the ones the API didn't list (`partitions`, then `env`) made it answer 403 to everyone but
owners.
"""
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.api.operations import constants
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user

SETTINGS = dict(
    block_fusion='off',
    env=dict(LOG_LEVEL='debug'),
    environment=dict(rust='fast'),
    keep_block_outputs=True,
    partitions=dict(by='day', start='2026-01-01'),
    variable_types=dict(day=dict(type='date')),
    worker_merge=False,
)


class PipelineSettingsRolesTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        self.path = Path(self.pipeline.config_path)
        self.path.write_text(yaml.safe_dump({
            **yaml.safe_load(self.path.read_text()), **SETTINGS}))
        Role.create_default_roles()

    async def ask(self, role, action, **options):
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            return await self.build_operation(
                action=action, resource='pipelines',
                user=create_user(roles_new=[Role.get_role(role)]), **options,
            ).execute()

    async def test_viewers_read_it(self):
        for role in ('Viewer', 'Editor'):
            with self.subTest(role):
                one = await self.ask(role, constants.DETAIL, pk=self.pipeline.uuid)
                self.assertIsNone(one.get('error'), one)
                for name, value in SETTINGS.items():
                    self.assertEqual(one['pipeline'][name], value)
                every = await self.ask(role, constants.LIST)
                self.assertIsNone(every.get('error'), every)
                self.assertIn(self.pipeline.uuid, [p['uuid'] for p in every['pipelines']])

    async def test_an_editor_saves_the_variables_and_a_wrong_map_is_refused(self):
        answer = await self.ask('Editor', constants.UPDATE, pk=self.pipeline.uuid,
                                payload=dict(pipeline=dict(env=dict(LOG_LEVEL='info'))))
        self.assertIsNone(answer.get('error'), answer)
        self.assertEqual(yaml.safe_load(self.path.read_text())['env'], dict(LOG_LEVEL='info'))
        answer = await self.ask('Editor', constants.UPDATE, pk=self.pipeline.uuid,
                                payload=dict(pipeline=dict(env={'1 A': 'x'})))
        self.assertIn('is not a name', str(answer.get('error')))
        self.assertEqual(
            Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path).env,
            dict(LOG_LEVEL='info'))
