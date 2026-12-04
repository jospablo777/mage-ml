"""
The Feature stores page's API (FEATURE_STORES_PAGE.md): the registry with each feature
service's signature, the signatures kept in the project and what changed since the newest,
and the page's actions. Feast itself is stubbed at parity.registry, skew and training_set;
integration_tests/feast covers the worker.
"""
import asyncio
import copy
import json
import os
from unittest.mock import patch

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.FeatureStoreResource import FeatureStoreResource
from mage_ai.feature_stores import signatures
from mage_ai.tests.base_test import TestCase

SNAPSHOT = dict(
    project='drivers', feast_version='0.50.0', digest='d1',
    entities=[dict(name='driver', join_keys=['driver_id'], value_type='INT64')],
    feature_views=[dict(
        name='driver_hourly_stats', online=True, ttl_seconds=86400,
        entity_columns=[dict(name='driver_id', dtype='Int64')],
        features=[dict(name='conv_rate', dtype='Float32'), dict(name='trips', dtype='Int64')],
        source=dict(path='data/driver_stats.parquet'),
    )],
    on_demand_feature_views=[],
    feature_services=[dict(name='driver_activity', projections=[dict(
        view='driver_hourly_stats', features=['conv_rate', 'trips'])])],
)


class FeatureStoreResourceTest(TestCase):
    def setUp(self):
        super().setUp()
        self.snapshot = copy.deepcopy(SNAPSHOT)
        settings = patch('mage_ai.feature_stores.parity._settings',
                         return_value=dict(repo='feature_repo', worker='feast'))
        registry = patch('mage_ai.feature_stores.parity.registry',
                         side_effect=lambda *a, **k: copy.deepcopy(self.snapshot))
        repo = patch('mage_ai.api.resources.FeatureStoreResource.get_repo_path',
                     return_value=self.repo_path)
        for p in (settings, registry, repo):
            p.start()
            self.addCleanup(p.stop)
        folder = os.path.join(self.repo_path, signatures.FOLDER)
        self.addCleanup(lambda: __import__('shutil').rmtree(folder, ignore_errors=True))

    def get(self):
        return asyncio.run(FeatureStoreResource.member('default', None)).model

    def act(self, **payload):
        resource = asyncio.run(FeatureStoreResource.member('default', None))
        asyncio.run(resource.update(payload))
        return resource.model

    def test_the_registry_and_each_services_signature(self):
        model = self.get()
        self.assertTrue(model['configured'])
        self.assertIsNone(model['error'])
        [service] = model['services']
        self.assertEqual(service['name'], 'driver_activity')
        self.assertEqual([f['ref'] for f in service['signature']['features']],
                         ['driver_hourly_stats:conv_rate', 'driver_hourly_stats:trips'])
        self.assertEqual((service['saved'], service['compared']), ([], None))

    def test_a_saved_signature_is_kept_once_and_compared_after_a_change(self):
        saved = self.act(action='save_signature', service='driver_activity')['result']
        again = self.act(action='save_signature', service='driver_activity')['result']
        self.assertEqual(saved['path'], again['path'])
        self.assertTrue(saved['path'].startswith('feature_signatures/driver_activity/'))
        with open(os.path.join(self.repo_path, saved['path'])) as file:
            self.assertEqual(json.load(file)['feature_service'], 'driver_activity')
        [service] = self.get()['services']
        self.assertEqual(service['compared'], dict(same=True, differences=[], notes=[]))

        self.snapshot['feature_views'][0]['features'][1]['dtype'] = 'Float64'
        self.snapshot['feature_views'][0]['ttl_seconds'] = 3600
        [service] = self.get()['services']
        self.assertFalse(service['compared']['same'])
        self.assertEqual(service['compared']['differences'], [
            'feature driver_hourly_stats:trips is Float64, was Int64',
            'view driver_hourly_stats: its TTL changed (86400 to 3600)',
        ])

    def test_skew_and_training_sets_run_with_checked_inputs(self):
        with patch('mage_ai.feature_stores.parity.skew',
                   return_value=dict(same=True, entities=2)) as skew:
            result = self.act(action='skew', service='driver_activity',
                              entity_rows=[dict(driver_id=1001), dict(driver_id=1002)])['result']
        self.assertEqual((result['same'], result['action']), (True, 'skew'))
        self.assertEqual(skew.call_args.args[1:], ('driver_activity',
                                                    [dict(driver_id=1001), dict(driver_id=1002)]))

        out = os.path.join(self.repo_path, 'data', 'training.parquet')
        with patch('mage_ai.feature_stores.parity.training_set',
                   return_value=dict(rows=3, out=out, leaked={})) as training:
            result = self.act(action='training_set', service='driver_activity',
                              entities='data/entities.parquet',
                              out='data/training.parquet')['result']
        self.assertEqual((result['rows'], result['out']), (3, 'data/training.parquet'))
        self.assertEqual(training.call_args.args[2],
                         os.path.join(self.repo_path, 'data', 'entities.parquet'))

        for payload, message in (
            (dict(action='skew', service='driver_activity', entity_rows='1001'), 'entity_rows'),
            (dict(action='training_set', service='driver_activity', entities='/etc/passwd',
                  out='x.parquet'), 'paths in the project'),
            (dict(action='delete', service='driver_activity'), 'action is'),
            (dict(action='skew'), 'Name the feature service'),
        ):
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(ApiError, message):
                    self.act(**payload)

    def test_without_settings_the_page_says_what_to_add(self):
        with patch('mage_ai.feature_stores.parity._settings', return_value={}):
            model = self.get()
        self.assertFalse(model['configured'])
        self.assertIn('feature_store: {repo: feature_repo, worker: feast}', model['error'])
        with self.assertRaises(ApiError):
            asyncio.run(FeatureStoreResource.member('other', None))
