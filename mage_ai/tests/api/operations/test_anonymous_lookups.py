"""
A caller without a session gets the same refusal for a record that exists and for one that
does not. The record was looked up before the caller's scope was checked, so the answer was
403 for an existing pipeline, user, role, permission, block or project file and 404 for a
missing one: anyone with the frontend's public API key could list them by trying names and
ids (Linux campaign).
"""
import os
from unittest.mock import patch

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user


@patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', 1)
class AnonymousLookupTest(BaseApiTestCase):
    async def answer(self, action, resource, pk, parent=None):
        options = {}
        if parent:
            options = dict(resource_parent=parent[0], resource_parent_id=parent[1])
        result = await BaseOperation(action=action, pk=pk, resource=resource, user=None,
                                     **options).execute()
        error = result.get('error') or {}
        return error.get('code'), error.get('type'), error.get('message')

    async def test_existing_and_missing_records_are_refused_alike(self):
        user = create_user(email='someone@example.com')
        pipeline = create_pipeline_with_blocks('anonymous lookups', self.repo_path)
        block = next(iter(pipeline.blocks_by_uuid))
        project = os.path.basename(self.repo_path)
        pairs = [
            ('pipelines', pipeline.uuid, 'no_such_pipeline', None),
            ('users', user.id, 987654, None),
            ('files', f'{project}/io_config.yaml', f'{project}/no_such_file.yaml', None),
            ('blocks', block, 'no_such_block', ('pipelines', pipeline.uuid)),
        ]
        for resource, there, missing, parent in pairs:
            for action in (OperationType.DETAIL, OperationType.DELETE):
                with self.subTest(resource=resource, action=action):
                    existing = await self.answer(action, resource, there, parent)
                    absent = await self.answer(action, resource, missing, parent)
                    self.assertEqual(existing[:2], (403, 'unauthorized_access'))
                    self.assertEqual(absent, existing)

    async def test_a_signed_in_owner_still_hears_what_is_missing(self):
        result = await BaseOperation(
            action=OperationType.DETAIL, pk=987654, resource='users',
            user=create_user(_owner=True),
        ).execute()
        self.assertEqual(result['error']['code'], 404)

    def test_an_action_open_to_callers_without_a_session_is_not_refused(self):
        """
        Signing in is open to a caller without a session (the public scope only): the
        refusal checks the refused cases, and a check that also refused this one, every
        sign-in, passed them (mutation testing, Linux campaign).
        """
        from mage_ai.api.policies.SessionPolicy import SessionPolicy

        SessionPolicy.refuse_without_session(OperationType.CREATE)
