"""
The runs and block runs lists sort by a column of their table only. The sort took a name and a
direction from the query and called getattr(Model, name), then that attribute's method named by
the direction: `order_by[]=query delete` ran PipelineRun.query.delete() inside a GET (rolled back
only because the next step failed), and `order_by[]=metadata clear` cleared the server's
SQLAlchemy metadata and answered 200 (Linux campaign).
"""
from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.orchestration.db.models.schedules import PipelineRun
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import (
    create_pipeline_run_with_schedule,
    create_pipeline_with_blocks,
    create_user,
)


class SortColumnsTest(BaseApiTestCase):
    async def listed(self, resource, key, value):
        return await BaseOperation(
            action=OperationType.LIST, resource=resource, query={key: [value]},
            user=create_user(_owner=True),
        ).execute()

    async def test_a_name_that_is_not_a_column_is_a_400_and_calls_nothing(self):
        pipeline = create_pipeline_with_blocks('sort columns', self.repo_path)
        create_pipeline_run_with_schedule(pipeline_uuid=pipeline.uuid)
        runs = PipelineRun.query.count()
        metadata_tables = len(PipelineRun.metadata.tables)
        for resource, key, value in (
            ('pipeline_runs', 'order_by[]', 'query delete'),
            ('pipeline_runs', 'order_by[]', 'metadata clear'),
            ('pipeline_runs', 'order_by[]', 'id drop'),
            ('pipeline_runs', 'order_by[]', 'no_such_column'),
            ('block_runs', 'order_by', 'query delete'),
            ('block_runs', 'order_by', 'id __class__'),
        ):
            with self.subTest(resource=resource, value=value):
                error = (await self.listed(resource, key, value)).get('error') or {}
                self.assertEqual(error.get('code'), 400, error)
        self.assertEqual(PipelineRun.query.count(), runs)
        self.assertEqual(len(PipelineRun.metadata.tables), metadata_tables)

    async def test_a_column_and_a_direction_still_sort(self):
        pipeline = create_pipeline_with_blocks('sort columns ok', self.repo_path)
        create_pipeline_run_with_schedule(pipeline_uuid=pipeline.uuid)
        for resource, key, value in (
            ('pipeline_runs', 'order_by[]', 'execution_date desc'),
            ('pipeline_runs', 'order_by[]', 'id'),
            ('block_runs', 'order_by', 'started_at asc'),
        ):
            with self.subTest(resource=resource, value=value):
                self.assertNotIn('error', await self.listed(resource, key, value))

    async def test_the_direction_given_is_the_order(self):
        """
        The test above checked that a column sorts without an error, not that it sorts: a
        sort_expression that returned nothing left the list in its default order, newest
        first, and passed (mutation testing, Linux campaign).
        """
        pipeline = create_pipeline_with_blocks('sort columns order', self.repo_path)
        for _ in range(3):
            create_pipeline_run_with_schedule(pipeline_uuid=pipeline.uuid)
        for resource, key, direction in (
            ('pipeline_runs', 'order_by[]', 'asc'),
            ('pipeline_runs', 'order_by[]', 'desc'),
            ('block_runs', 'order_by', 'asc'),
            ('block_runs', 'order_by', 'desc'),
        ):
            with self.subTest(resource=resource, direction=direction):
                listed = await self.listed(resource, key, f'id {direction}')
                ids = [record['id'] for record in listed[resource]]
                self.assertGreater(len(ids), 1, listed)
                self.assertEqual(ids, sorted(ids, reverse=direction == 'desc'))
