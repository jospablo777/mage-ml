"""
Promotions through the API (resources Promotion and PromotionRequest): a pipeline proposed to
an environment of environments.yaml, listed and read with its diffs there, approved, and the
refusals answered 400 and 409, not 500.
"""
import os
import tempfile
import textwrap
from pathlib import Path
from unittest.mock import patch

from mage_ai.api.operations import constants
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class PromotionsApiTest(BaseApiTestCase):
    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return (response.get('error') or {}).get('code'), response

    async def test_propose_list_read_and_approve(self):
        target = tempfile.mkdtemp()
        init_repo(os.path.join(target, 'prod'))
        Path(self.repo_path, 'environments.yaml').write_text(textwrap.dedent(f'''
            environments:
              prod:
                path: {os.path.join(target, 'prod')}
        '''))
        pipeline = Pipeline.create('api_prices', repo_path=self.repo_path)
        block = Block.create('api_load', 'data_loader', self.repo_path, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text('@data_loader\ndef load(*a, **k):\n    return 1\n')

        code, listed = await self.answer(action=constants.LIST, resource='promotion_requests')
        self.assertIsNone(code, listed)
        self.assertEqual([e['name'] for e in listed['promotion_requests']], ['prod'])

        code, proposed = await self.answer(
            action=constants.CREATE, resource='promotion_requests',
            payload={'promotion_request': {'pipeline_uuid': 'api_prices',
                                           'environment': 'prod', 'note': 'first'}})
        self.assertIsNone(code, proposed)
        promotion_id = proposed['promotion_request']['promotion']['id']

        # On the target.
        with patch('mage_ai.api.resources.PromotionResource._repo',
                   return_value=os.path.join(target, 'prod')):
            code, found = await self.answer(action=constants.LIST, resource='promotions')
            self.assertEqual([p['id'] for p in found['promotions']], [promotion_id])
            code, detail = await self.answer(action=constants.DETAIL, resource='promotions',
                                             pk=promotion_id)
            self.assertIsNone(code, detail)
            paths = [d['path'] for d in detail['promotion']['diffs']]
            self.assertIn('data_loaders/api_load.py', paths)
            code, applied = await self.answer(
                action=constants.UPDATE, resource='promotions', pk=promotion_id,
                payload={'promotion': {'decision': 'approve', 'comment': 'ok'}})
            self.assertIsNone(code, applied)
            self.assertEqual(applied['promotion']['status'], 'applied')
            code, again = await self.answer(
                action=constants.UPDATE, resource='promotions', pk=promotion_id,
                payload={'promotion': {'decision': 'approve'}})
            self.assertEqual(code, 409, again)
            code, missing = await self.answer(action=constants.DETAIL, resource='promotions',
                                              pk='nope')
            self.assertEqual(code, 404, missing)
            for bundle, message in (('', 'is required'), ('***', 'not base64'),
                                    ('bm90IGEgemlw', 'not a zip')):
                code, bad = await self.answer(
                    action=constants.CREATE, resource='promotions',
                    payload={'promotion': {'bundle': bundle}})
                self.assertEqual(code, 400, bad)
                self.assertIn(message, bad['error']['message'])

    async def test_an_unknown_environment_is_a_400(self):
        code, response = await self.answer(
            action=constants.CREATE, resource='promotion_requests',
            payload={'promotion_request': {'pipeline_uuid': 'x', 'environment': 'nowhere'}})
        self.assertEqual(code, 400, response)
        self.assertIn('No environment nowhere', response['error']['message'])
