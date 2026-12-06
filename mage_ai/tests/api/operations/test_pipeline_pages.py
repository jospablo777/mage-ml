"""
Pages of the pipelines list hold each pipeline once, in name order. A pipeline the cache did
not have (added on disk: a git pull, a copied folder) was loaded last and put at the end of
its page, where the one fetched past the page was dropped: it was on no page, and the next
page repeated another (I-902).
"""
from unittest.mock import patch

from mage_ai.api.operations import constants
from mage_ai.cache.pipeline import PipelineCache
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class PipelinePagesTest(BaseApiTestCase):
    async def page(self, offset, limit, **meta):
        response = await self.build_operation(
            action=constants.LIST,
            resource='pipelines',
            meta={'_limit': limit, '_offset': offset, **meta},
        ).execute()
        return [p['uuid'] for p in response['pipelines']], response['metadata']

    async def test_a_pipeline_the_cache_lacks_is_on_its_page_once(self):
        names = [f'page_{i:02d}' for i in range(7)]
        for name in names:
            Pipeline.create(name, repo_path=self.repo_path)
        get_model = PipelineCache.get_model

        def without_one(cache, model, repo_path=None):
            if model.get('uuid') == 'page_02':
                return {}
            return get_model(cache, model, repo_path=repo_path)

        with patch.object(PipelineCache, 'get_model', without_one):
            first, meta = await self.page(0, 4)
            second, _ = await self.page(4, 4)
        mine = [n for n in first + second if n.startswith('page_')]
        self.assertEqual(sorted(mine), names, (first, second))
        self.assertEqual(len(first + second), len(set(first + second)), (first, second))
        self.assertTrue(meta['next'])
        # Each page in name order.
        self.assertEqual(first, sorted(first))
        self.assertEqual(second, sorted(second))
