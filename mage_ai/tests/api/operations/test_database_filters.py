"""
The generic database lists (permissions, role permissions, user roles) filter by columns
only. Each query parameter went to getattr(Model, name) == value: any other name answered 500
with the traceback ("type object 'Permission' has no attribute 'status'"), 144 such answers in
`tools/query_fuzz.py` (Linux campaign).
"""
from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.orchestration.db.models.oauth import Permission, Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user


class DatabaseFiltersTest(BaseApiTestCase):
    async def listed(self, query):
        return await BaseOperation(
            action=OperationType.LIST, resource='permissions', query=query,
            user=create_user(_owner=True),
        ).execute()

    async def test_a_name_that_is_not_a_column_is_a_400(self):
        for name in ('status', 'query', 'metadata', 'user'):
            with self.subTest(name=name):
                error = (await self.listed({name: ['x']})).get('error') or {}
                self.assertEqual(error.get('code'), 400, error)
                self.assertIn('Filter by a column', error.get('message', ''))

    async def test_a_column_still_filters(self):
        role = Role.create(name='filters')
        permission = Permission.create(entity='GLOBAL', access=8, role_id=role.id)
        Permission.create(entity='GLOBAL', access=4)
        answer = await self.listed({'role_id': [str(role.id)]})
        self.assertNotIn('error', answer, answer)
        self.assertEqual([p['id'] for p in answer['permissions']], [permission.id])
