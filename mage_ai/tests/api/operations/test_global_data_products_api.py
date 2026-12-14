"""
Creating a global data product through the API (resource global_data_products). A create
without a uuid saved a product named null, and every create after it failed ("'<' not
supported between instances of 'str' and 'NoneType'") until the YAML was edited by hand; a
uuid written another way ("Sales Daily" for sales_daily) passed the check for an existing
product and replaced it (Linux campaign, L-062). A product's repo_path is where its file is
saved: a request's repo_path wrote the file into any folder the server can write (L-124).
"""
import shutil
import tempfile
from pathlib import Path

import yaml

from mage_ai.api.operations import constants
from mage_ai.data_preparation.models.global_data_product import GlobalDataProduct
from mage_ai.tests.api.operations.test_base import BaseApiTestCase

FILE = 'global_data_products.yaml'


class GlobalDataProductsApiTest(BaseApiTestCase):
    model_class = GlobalDataProduct

    def setUp(self):
        super().setUp()
        path = Path(self.repo_path, FILE)
        self.addCleanup(path.unlink, True)
        path.unlink(missing_ok=True)

    async def create(self, payload):
        response = await self.build_operation(
            action=constants.CREATE, payload=dict(global_data_product=payload),
            resource='global_data_products',
        ).execute()
        return response.get('error'), response

    def saved(self):
        path = Path(self.repo_path, FILE)
        return yaml.safe_load(path.read_text()) if path.exists() else {}

    async def test_a_product_needs_a_uuid(self):
        for payload in ({}, {'uuid': None}, {'uuid': '  '}, {'uuid': 3}):
            error, _ = await self.create(dict(payload, object_type='pipeline'))
            self.assertIsNotNone(error, payload)
            self.assertEqual(error['code'], 400, error)
            self.assertIn('uuid', error['message'])
        self.assertEqual(self.saved(), {})
        error, response = await self.create(dict(uuid='sales_daily', object_type='pipeline',
                                                 object_uuid='example_pipeline'))
        self.assertIsNone(error, response)

    async def test_a_uuid_written_another_way_does_not_replace_a_product(self):
        error, _ = await self.create(dict(uuid='sales_daily', object_type='pipeline',
                                          object_uuid='example_pipeline'))
        self.assertIsNone(error)
        error, _ = await self.create(dict(uuid='Sales Daily', object_type='pipeline',
                                          object_uuid='other_pipeline'))
        self.assertIsNotNone(error)
        self.assertIn('already exists', error['message'])
        self.assertEqual(self.saved()['sales_daily']['object_uuid'], 'example_pipeline')

    async def update(self, uuid, payload):
        response = await self.build_operation(
            action=constants.UPDATE, pk=uuid, payload=dict(global_data_product=payload),
            resource='global_data_products',
        ).execute()
        return response.get('error'), response

    async def test_a_product_is_saved_in_its_project_only(self):
        outside = tempfile.mkdtemp(prefix='campaign_outside_')
        self.addCleanup(shutil.rmtree, outside, True)
        product = dict(uuid='sales_daily', object_type='pipeline',
                       object_uuid='example_pipeline')
        for repo_path in (outside, '../../' + Path(outside).name):
            with self.subTest(create=repo_path):
                error, response = await self.create(dict(product, repo_path=repo_path))
                self.assertEqual((error or {}).get('code'), 400, response)
        error, response = await self.create(product)
        self.assertIsNone(error, response)
        saved = self.saved()['sales_daily']
        for repo_path in (outside, '../../' + Path(outside).name, 'elsewhere'):
            with self.subTest(update=repo_path):
                error, response = await self.update(
                    'sales_daily', dict(saved, uuid='sales_daily', repo_path=repo_path))
                self.assertEqual((error or {}).get('code'), 400, response)
        self.assertEqual(list(Path(outside).iterdir()), [])
        self.assertFalse(Path(self.repo_path, 'elsewhere').exists())
        # Its own folder, as the page sends it back, is kept.
        error, response = await self.update(
            'sales_daily', dict(saved, uuid='sales_daily', object_uuid='other_pipeline'))
        self.assertIsNone(error, response)
        self.assertEqual(self.saved()['sales_daily']['object_uuid'], 'other_pipeline')

    async def test_an_update_changes_only_what_it_sends(self):
        error, response = await self.create(dict(
            uuid='sales_daily', object_type='pipeline', object_uuid='example_pipeline',
            settings=dict(load=dict(partitions=1)), outdated_after=dict(hours=1)))
        self.assertIsNone(error, response)
        error, response = await self.update('sales_daily', dict(object_uuid='other_pipeline'))
        self.assertIsNone(error, response)
        saved = self.saved()
        self.assertEqual(list(saved), ['sales_daily'])
        self.assertEqual(saved['sales_daily']['object_uuid'], 'other_pipeline')
        self.assertEqual(saved['sales_daily']['object_type'], 'pipeline')
        self.assertEqual(saved['sales_daily']['settings'], dict(load=dict(partitions=1)))
        self.assertEqual(saved['sales_daily']['outdated_after'], dict(hours=1))
