"""
The runs and triggers lists take known statuses only, and an empty timestamp as none. Any other
status reached SQLAlchemy's Enum, which raised LookupError (500 with the traceback), and an
empty start_timestamp reached PostgreSQL as '' (tools/query_fuzz.py, Linux campaign).
"""
from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user


class StatusFiltersTest(BaseApiTestCase):
    async def listed(self, resource, query):
        return await BaseOperation(
            action=OperationType.LIST, resource=resource, query=query,
            user=create_user(_owner=True),
        ).execute()

    async def test_an_unknown_status_is_a_400(self):
        for resource, query in (
            ('pipeline_runs', {'status': ['abc']}),
            ('pipeline_runs', {'status[]': ['completed,abc']}),
            ('pipeline_schedules', {'status[]': ['abc']}),
        ):
            with self.subTest(resource=resource, query=query):
                error = (await self.listed(resource, query)).get('error') or {}
                self.assertEqual(error.get('code'), 400, error)
                self.assertIn('abc', error.get('message', ''))

    async def test_known_statuses_and_empty_values_still_list(self):
        for resource, query in (
            ('pipeline_runs', {'status': ['completed']}),
            ('pipeline_runs', {'status': ['COMPLETED']}),
            ('pipeline_runs', {'status': ['last_run_failed']}),
            ('pipeline_runs', {'status[]': ['failed,running']}),
            ('pipeline_runs', {'status': ['']}),
            ('pipeline_runs', {'start_timestamp': [''], 'end_timestamp': ['']}),
            ('pipeline_schedules', {'status[]': ['active,inactive']}),
        ):
            with self.subTest(resource=resource, query=query):
                answer = await self.listed(resource, query)
                self.assertNotIn('error', answer, answer)


class BlockRunsRunIdTest(BaseApiTestCase):
    async def test_a_run_id_that_is_not_a_whole_number_is_a_400(self):
        """is_number passes 1e400 and 1.5, which int() refused: 500 with the traceback."""
        for value in ('1e400', '1.5', 'abc'):
            with self.subTest(value=value):
                answer = await BaseOperation(
                    action=OperationType.LIST, resource='block_runs',
                    query={'pipeline_run_id': [value]}, user=create_user(_owner=True),
                ).execute()
                error = answer.get('error') or {}
                self.assertEqual(error.get('code'), 400, error)
                self.assertIn('whole number', error.get('message', ''))
