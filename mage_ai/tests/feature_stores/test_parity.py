"""
Training and serving parity with Feast: a feature service's signature from a registry
snapshot, and what changed since a model was trained on it. The registry reads themselves
run with Feast in a worker (integration_tests/feast/test_parity.py).
"""
import copy
from pathlib import Path
from unittest.mock import patch

from mage_ai.cli.feature_stores import _entity_rows
from mage_ai.feature_stores import parity
from mage_ai.tests.base_test import TestCase


def snapshot():
    return dict(
        project='shop', digest='r1',
        entities=[dict(name='driver', join_keys=['driver_id'], value_type='ValueType.INT64')],
        feature_views=[dict(
            name='driver_stats', entities=['driver'],
            entity_columns=[dict(name='driver_id', dtype='Int64')],
            features=[dict(name='trips', dtype='Int64'), dict(name='rating', dtype='Float64'),
                      dict(name='city', dtype='String')],
            ttl_seconds=604800.0, online=True,
            source=dict(name='stats', type='FileSource', timestamp_field='event_timestamp'),
        )],
        on_demand_feature_views=[dict(
            name='rating_scaled', features=[dict(name='scaled', dtype='Float64')],
            sources=['driver_stats'], mode='python', transformation_sha256='t1',
        )],
        feature_services=[dict(name='driver_model', projections=[
            dict(view='driver_stats', features=['trips', 'rating']),
            dict(view='rating_scaled', features=['scaled']),
        ])],
    )


class SignatureTest(TestCase):
    def test_a_signature_names_the_features_in_order_and_what_they_come_from(self):
        found = parity.signature(snapshot(), 'driver_model')
        self.assertEqual([f['ref'] for f in found['features']], [
            'driver_stats:trips', 'driver_stats:rating', 'rating_scaled:scaled'])
        self.assertEqual(found['features'][0]['dtype'], 'Int64')
        self.assertEqual(found['entities'], {'driver_id': 'Int64'})
        self.assertEqual(found['views']['rating_scaled']['transformation'], 't1')
        self.assertEqual(found['registry_digest'], 'r1')
        with self.assertRaisesRegex(parity.FeatureStoreError, 'has driver_model'):
            parity.signature(snapshot(), 'missing')

    def test_each_change_a_model_depends_on_is_named(self):
        trained = parity.signature(snapshot(), 'driver_model')
        changed = snapshot()
        view = changed['feature_views'][0]
        view['features'][1]['dtype'] = 'Float32'
        view['ttl_seconds'] = 86400.0
        view['source']['timestamp_field'] = 'created'
        changed['on_demand_feature_views'][0]['transformation_sha256'] = 't2'
        changed['feature_services'][0]['projections'][0]['features'] = ['rating', 'trips', 'city']
        changed['digest'] = 'r2'
        result = parity.compare(trained, parity.signature(changed, 'driver_model'))
        self.assertFalse(result['same'])
        found = '\n'.join(result['differences'])
        for expected in [
            'feature driver_stats:city was added',
            'the features are in another order',
            'feature driver_stats:rating is Float32, was Float64',
            'view driver_stats: its TTL changed (604800.0 to 86400.0)',
            'view driver_stats: its source changed',
            'view rating_scaled: its transformation code changed',
        ]:
            self.assertIn(expected, found)

    def test_a_registry_change_elsewhere_is_only_a_note(self):
        trained = parity.signature(snapshot(), 'driver_model')
        other = copy.deepcopy(snapshot())
        other['digest'] = 'r2'
        other['feature_views'].append(dict(
            name='unrelated', entities=[], entity_columns=[], features=[], ttl_seconds=None,
            online=True, source=None))
        result = parity.compare(trained, parity.signature(other, 'driver_model'))
        self.assertTrue(result['same'])
        self.assertEqual(result['notes'],
                         ['The registry changed, but nothing this feature service reads.'])


class SettingsTest(TestCase):
    def test_the_repository_and_worker_must_be_found(self):
        with patch.object(parity, '_settings', return_value={}):
            with self.assertRaisesRegex(parity.FeatureStoreError, 'feature_store.repo'):
                parity.resolve(self.repo_path)
        folder = Path(self.repo_path) / 'feature_repo_test'
        folder.mkdir(exist_ok=True)
        with patch.object(parity, '_settings', return_value=dict(repo='feature_repo_test')):
            with self.assertRaisesRegex(parity.FeatureStoreError, 'no feature_store.yaml'):
                parity.resolve(self.repo_path)
            (folder / 'feature_store.yaml').write_text('project: shop\n')
            with patch('mage_ai.data_preparation.environments.named_workers',
                       return_value={}):
                with self.assertRaisesRegex(parity.FeatureStoreError,
                                            'mage workers new feast --template feast'):
                    parity.resolve(self.repo_path)

    def test_entities_from_the_command_line(self):
        self.assertEqual(_entity_rows(['driver_id=1001,1002', 'region=eu,us']), [
            dict(driver_id=1001, region='eu'), dict(driver_id=1002, region='us')])


class CommandTest(TestCase):
    def test_compare_says_what_changed_and_exits_with_1(self):
        import json
        import tempfile

        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        saved = Path(tempfile.mkdtemp()) / 'driver_model.json'
        saved.write_text(json.dumps(parity.signature(snapshot(), 'driver_model')))
        changed = snapshot()
        changed['feature_views'][0]['ttl_seconds'] = 60.0
        with patch.object(parity, 'registry', return_value=snapshot()):
            same = CliRunner().invoke(app, ['feature-store', 'compare', str(saved),
                                            self.repo_path])
        with patch.object(parity, 'registry', return_value=changed):
            different = CliRunner().invoke(app, ['feature-store', 'compare', str(saved),
                                                 self.repo_path])
        self.assertEqual(same.exit_code, 0, same.output)
        self.assertIn('driver_model is as the model was trained on it', same.output)
        self.assertEqual(different.exit_code, 1, different.output)
        self.assertIn('view driver_stats: its TTL changed (604800.0 to 60.0)', different.output)
