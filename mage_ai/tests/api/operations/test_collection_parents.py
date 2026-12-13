"""
A resource listed under a parent it is not listed under is not found. Each such collection
reads its parent's model (a trigger's id, a pipeline's uuid), which another parent's model
lacks: GET /api/pipelines/<uuid>/pipeline_runs and 16 more nested lists answered 500 with a
traceback, such as "'Pipeline' object has no attribute 'id'" (Linux campaign).
"""
import json
from pathlib import Path

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.api.resources.BaseResource import BaseResource
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user

ROOT = Path(__file__).resolve().parents[4]


class CollectionParentsTest(BaseApiTestCase):
    async def listed(self, resource, parent, parent_id):
        return await BaseOperation(
            action=OperationType.LIST, resource=resource, resource_parent=parent,
            resource_parent_id=parent_id, user=create_user(_owner=True), query={},
        ).execute()

    async def test_a_list_under_another_parent_is_not_found(self):
        pipeline = create_pipeline_with_blocks('collection parents', self.repo_path)
        schedule = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid)
        for resource, parent, parent_id in (
            ('pipeline_runs', 'pipelines', pipeline.uuid),
            ('block_runs', 'pipelines', pipeline.uuid),
            ('pipeline_schedules', 'pipeline_schedules', schedule.id),
            ('pipeline_execution_frameworks', 'pipelines', pipeline.uuid),
        ):
            with self.subTest(resource=resource, parent=parent):
                error = (await self.listed(resource, parent, parent_id)).get('error') or {}
                self.assertEqual(error.get('code'), 404, error)
                self.assertNotIn('Traceback', json.dumps(error))

    async def test_the_lists_under_their_own_parents_still_answer(self):
        pipeline = create_pipeline_with_blocks('collection parents ok', self.repo_path)
        schedule = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid)
        for resource, parent, parent_id in (
            ('pipeline_runs', 'pipeline_schedules', schedule.id),
            ('pipeline_schedules', 'pipelines', pipeline.uuid),
        ):
            with self.subTest(resource=resource, parent=parent):
                answer = await self.listed(resource, parent, parent_id)
                self.assertNotIn('error', answer, answer)

    def test_the_contract_s_nested_lists_are_declared(self):
        """Every nested route of the API's contract names a parent its resource declares."""
        import importlib

        from mage_ai.shared.strings import classify, singularize

        paths = json.loads((ROOT / 'contracts' / 'openapi.json').read_text())['paths']
        for path in paths:
            parts = path.strip('/').split('/')
            if len(parts) != 4 or parts[0] != 'api' or not parts[2].startswith('{'):
                continue
            parent, child = parts[1], parts[3]
            name = f'{classify(singularize(child))}Resource'
            try:
                module = importlib.import_module(f'mage_ai.api.resources.{name}')
            except ModuleNotFoundError:
                continue
            resource = getattr(module, name)
            allowed = resource.collection_parents
            with self.subTest(path=path):
                self.assertTrue(allowed is None or parent in allowed, (path, allowed))
        self.assertIsNone(BaseResource.collection_parents)


class MemberParentsTest(BaseApiTestCase):
    """One record under a parent it is not found under: 18 such routes answered 500 with a
    traceback, such as GET /api/block_runs/<id>/outputs/<pk> ("'BlockRun' object has no
    attribute 'get_block'")."""

    async def test_a_record_under_another_parent_is_not_found(self):
        pipeline = create_pipeline_with_blocks('member parents', self.repo_path)
        schedule = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid)
        block = next(iter(pipeline.blocks_by_uuid))
        for resource, parent, parent_id, pk in (
            ('blocks', 'pipeline_schedules', schedule.id, block),
            ('outputs', 'pipeline_schedules', schedule.id, block),
            ('pipeline_execution_frameworks', 'pipelines', pipeline.uuid, 'x'),
        ):
            with self.subTest(resource=resource, parent=parent):
                answer = await BaseOperation(
                    action=OperationType.DETAIL, resource=resource, pk=pk,
                    resource_parent=parent, resource_parent_id=parent_id,
                    user=create_user(_owner=True), query={},
                ).execute()
                error = answer.get('error') or {}
                self.assertEqual(error.get('code'), 404, error)

    async def test_a_block_under_its_pipeline_still_answers(self):
        pipeline = create_pipeline_with_blocks('member parents ok', self.repo_path)
        block = next(iter(pipeline.blocks_by_uuid))
        answer = await BaseOperation(
            action=OperationType.DETAIL, resource='blocks', pk=block,
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
            user=create_user(_owner=True), query={},
        ).execute()
        self.assertNotIn('error', answer, answer)


class IntegrationSourceMissingBlockTest(BaseApiTestCase):
    async def test_a_block_the_pipeline_does_not_have_is_not_found(self):
        """GET /api/pipelines/<uuid>/integration_sources/<block> for a block the pipeline
        does not have read its state from None and answered 500 (Linux campaign)."""
        pipeline = create_pipeline_with_blocks('integration source missing', self.repo_path)
        answer = await BaseOperation(
            action=OperationType.DETAIL, resource='integration_sources', pk='no_such_block',
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
            user=create_user(_owner=True), query={},
        ).execute()
        error = answer.get('error') or {}
        self.assertEqual(error.get('code'), 404, error)
        self.assertIn('no_such_block', error.get('message', ''))


class CreateParentsTest(BaseApiTestCase):
    async def test_a_create_under_a_parent_it_does_not_read_is_refused(self):
        """POST /api/pipelines/<uuid>/interactions and 9 more creates under a parent their
        resource does not read answered 500 with a traceback, such as "'Pipeline' object has
        no attribute 'pipeline'" (Linux campaign)."""
        pipeline = create_pipeline_with_blocks('create parents', self.repo_path)
        for resource in ('interactions', 'pipeline_execution_frameworks',
                         'version_control_branches', 'version_control_files'):
            with self.subTest(resource=resource):
                answer = await BaseOperation(
                    action=OperationType.CREATE, resource=resource,
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                    payload={resource[:-1] if not resource.endswith('ches') else
                             resource[:-2]: {}},
                    user=create_user(_owner=True), query={},
                ).execute()
                error = answer.get('error') or {}
                self.assertEqual(error.get('code'), 400, error)
                self.assertEqual(error.get('type'), 'parent_required', error)
