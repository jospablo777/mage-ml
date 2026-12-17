"""
Requests the API should refuse, answered as refusals (400, 404), not as failures (500): a
probe of every resource with odd ids and paging found 98 such 500s (I-871).
"""
from unittest.mock import patch

from mage_ai.api.operations import constants
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class OddRequestsTest(BaseApiTestCase):
    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return (response.get('error') or {}).get('code'), response

    async def test_paging_that_is_not_a_number_is_a_400(self):
        for meta in ({'_limit': 'abc'}, {'_offset': 'abc'}, {'_limit': ['1', 'x']}):
            code, response = await self.answer(
                action=constants.LIST, resource='pipeline_runs', meta=meta)
            self.assertEqual(code, 400, response)
            self.assertIn('is a whole number', response['error']['message'])

    async def test_empty_paging_reads_as_none(self):
        """`_limit=` and `_offset=`, empty, reached each resource's int('') and answered 500
        on 15 lists (Linux campaign)."""
        for resource in ('pipeline_runs', 'pipelines', 'users', 'tags', 'block_runs'):
            for meta in ({'_limit': ''}, {'_offset': ''}, {'_limit': ['']}):
                with self.subTest(resource=resource, meta=meta):
                    code, response = await self.answer(
                        action=constants.LIST, resource=resource, meta=dict(meta))
                    self.assertIsNone(code, response)

    async def test_a_negative_offset_reads_as_0(self):
        """PostgreSQL refuses OFFSET -1 (SQLite, which these tests use, reads it as 0): the
        runs list answered 500 there."""
        operation = self.build_operation(action=constants.LIST, resource='pipeline_runs',
                                         meta={'_offset': '-1'})
        await operation.execute()
        self.assertEqual(operation.meta['_offset'], 0)

    async def test_a_nul_in_a_query_value_is_a_400(self):
        """PostgreSQL takes no NUL in text: `pipeline_uuid=%00` on the runs list, and the
        same on the triggers list, answered 500 there (Linux campaign)."""
        for resource, key in (('pipeline_runs', 'pipeline_uuid'),
                              ('pipeline_runs', 'pipeline_uuid[]'),
                              ('pipeline_schedules', 'name')):
            with self.subTest(resource=resource, key=key):
                code, response = await self.answer(
                    action=constants.LIST, resource=resource, query={key: ['a\x00b']})
                self.assertEqual(code, 400, response)
                self.assertIn('NUL', response['error']['message'])

    async def test_a_nul_in_a_path_id_is_a_404(self):
        """PostgreSQL takes no NUL in text: `/api/pipeline_schedules/%00/pipeline_runs/%00`
        looked the parent up with it and answered 500 there (Linux campaign). No record has
        a NUL in its id, so it is answered before any lookup; get_by_id raises as psycopg2
        does, since SQLite, which these tests use, takes a NUL."""
        def get_by_id(model_id):
            if '\x00' in str(model_id):
                raise ValueError('A string literal cannot contain NUL (0x00) characters.')

        with patch.object(PipelineSchedule, 'get_by_id', side_effect=get_by_id):
            for parent_id, pk in (('\x00', '\x00'), ('\x00', '1'), ('1', 'a\x00')):
                with self.subTest(parent_id=parent_id, pk=pk):
                    code, response = await self.answer(
                        action=constants.DETAIL, resource='pipeline_runs', pk=pk,
                        resource_parent='pipeline_schedules', resource_parent_id=parent_id)
                    self.assertEqual(code, 404, response)

    async def test_a_page_holds_at_most_10000_records(self):
        """
        A list took any `_limit` up to 2^31: the runs list with 100,000 runs answered in 18.9 s
        with all of them. A page holds MAX_PAGE_SIZE (10,000) at most, with metadata.next
        true when there are more (owner's decision, Linux campaign).
        """
        self.assertEqual(constants.MAX_PAGE_SIZE, 10_000)
        for name in range(5):
            PipelineSchedule.create(name=f'page_{name}', pipeline_uuid='p',
                                    repo_path=self.repo_path)
        with patch('mage_ai.api.operations.base.MAX_PAGE_SIZE', 3):
            code, response = await self.answer(
                action=constants.LIST, resource='pipeline_schedules', meta={'_limit': '100'})
        self.assertIsNone(code, response)
        self.assertEqual(len(response['pipeline_schedules']), 3)
        self.assertTrue(response['metadata']['next'])

    async def test_a_negative_limit_reads_as_0(self):
        """PostgreSQL refuses LIMIT -1 and less (500); SQLite reads it as no limit, which
        would pass the page's cap."""
        for limit in ('-1', '-2', '-5'):
            with self.subTest(limit=limit):
                operation = self.build_operation(action=constants.LIST,
                                                 resource='pipeline_runs',
                                                 meta={'_limit': limit})
                await operation.execute()
                self.assertEqual(operation.meta['_limit'], 0)

    async def test_paging_past_the_database_is_capped(self):
        code, response = await self.answer(
            action=constants.LIST, resource='pipeline_runs',
            meta={'_limit': '99999999999999999999', '_offset': '0'})
        self.assertIsNone(code, response)

    async def test_an_unknown_resource_is_a_404(self):
        for resource in ('s', 'async_bases', 'no_such_things'):
            code, response = await self.answer(action=constants.DETAIL, resource=resource,
                                               pk='1')
            self.assertEqual(code, 404, response)
            self.assertIn(f'no API resource named {resource}', response['error']['message'])

    async def test_a_member_that_is_not_there_is_a_404(self):
        cases = [
            ('pipelines', 'nonexistent'),
            ('client_pages', 'nonexistent'),
            ('block_run_approvals', 'not-a-number'),
            ('block_run_approvals', '99999999999999999999'),
            ('outputs', 'block_without_its_pipeline'),
            ('block_layout_items', 'item_without_its_page'),
            ('kernel_processes', '-1'),
        ]
        for resource, pk in cases:
            with self.subTest(resource=resource, pk=pk):
                code, response = await self.answer(action=constants.DETAIL,
                                                   resource=resource, pk=pk)
                self.assertEqual(code, 404, response)

    async def test_the_compute_service_of_a_project_without_emr(self):
        """The standalone service's credentials and steps are none: to_dict iterated None and
        the compute page's request failed on every project without EMR."""
        code, response = await self.answer(action=constants.DETAIL,
                                           resource='compute_services',
                                           pk='compute_service')
        self.assertIsNone(code, response)
        self.assertEqual(response['compute_service']['connection_credentials'], [])
