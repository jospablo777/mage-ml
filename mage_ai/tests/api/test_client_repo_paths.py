"""
A project folder a request names (repo_path) is one of the server's: the files, pipelines and
global data products lists read only folders inside the project the server was started on,
whatever path the request gives.
"""
import os
import shutil
import tempfile
from pathlib import Path

import yaml

from mage_ai.api.operations import constants
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class ClientRepoPathTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        # A folder beside the project, with what each list would read there.
        self.outside = tempfile.mkdtemp(prefix='campaign_outside_')
        self.addCleanup(shutil.rmtree, self.outside, True)
        Path(self.outside, 'not_for_the_api.txt').write_text('private')
        pipeline = Path(self.outside, 'pipelines', 'outside_pipeline')
        pipeline.mkdir(parents=True)
        (pipeline / 'metadata.yaml').write_text(yaml.safe_dump(dict(
            name='outside_pipeline', uuid='outside_pipeline', type='python', blocks=[])))
        Path(self.outside, 'global_data_products.yaml').write_text(yaml.safe_dump(dict(
            outside_product=dict(object_type='pipeline', object_uuid='outside_pipeline'))))

    async def listed(self, resource, repo_path):
        response = await self.build_operation(
            action=constants.LIST, resource=resource, query=dict(repo_path=[repo_path]),
        ).execute()
        return response

    async def test_a_folder_outside_the_project_is_refused(self):
        relative = os.path.relpath(self.outside, self.repo_path)
        for resource in ('files', 'pipelines', 'global_data_products'):
            for repo_path in (self.outside, relative):
                with self.subTest(resource=resource, repo_path=repo_path):
                    response = await self.listed(resource, repo_path)
                    self.assertNotIn('not_for_the_api', str(response))
                    self.assertNotIn('outside_pipeline', str(response))
                    self.assertNotIn('outside_product', str(response))
                    self.assertEqual((response.get('error') or {}).get('code'), 400, response)

    async def test_a_product_of_a_project_outside_is_refused(self):
        relative = os.path.relpath(self.outside, self.repo_path)
        for project in (self.outside, relative):
            with self.subTest(project=project):
                response = await self.build_operation(
                    action=constants.DETAIL, resource='global_data_products',
                    pk='outside_product', query=dict(project=[project]),
                ).execute()
                self.assertNotIn('outside_pipeline', str(response))
                self.assertEqual((response.get('error') or {}).get('code'), 400, response)

    async def test_the_projects_own_folder_is_read(self):
        Path(self.repo_path, 'inside_file.txt').write_text('x')
        self.addCleanup(Path(self.repo_path, 'inside_file.txt').unlink, True)
        response = await self.listed('files', self.repo_path)
        self.assertIsNone(response.get('error'), response)
        self.assertIn('inside_file.txt', str(response))
        for resource in ('pipelines', 'global_data_products'):
            with self.subTest(resource=resource):
                response = await self.listed(resource, self.repo_path)
                self.assertIsNone(response.get('error'), response)

    async def test_a_project_is_created_inside_the_server_folder_only(self):
        relative = os.path.relpath(self.outside, self.repo_path)
        for payload in (dict(uuid='made', repo_path=self.outside),
                        dict(uuid='made', repo_path=relative),
                        dict(uuid=os.path.join(relative, 'made')),
                        dict(uuid=os.path.join(self.outside, 'made'))):
            with self.subTest(payload=payload):
                response = await self.build_operation(
                    action=constants.CREATE, resource='projects',
                    payload=dict(project=dict(payload, type='standalone')),
                ).execute()
                self.assertEqual((response.get('error') or {}).get('code'), 400, response)
                self.assertFalse(Path(self.outside, 'made').exists())
        response = await self.build_operation(
            action=constants.CREATE, resource='projects',
            payload=dict(project=dict(uuid='made_inside', type='standalone')),
        ).execute()
        self.addCleanup(shutil.rmtree, Path(self.repo_path, 'made_inside'), True)
        self.assertIsNone(response.get('error'), response)
        self.assertTrue(Path(self.repo_path, 'made_inside', 'metadata.yaml').exists())

    async def test_a_folder_of_the_project_that_is_not_there_is_a_404(self):
        response = await self.listed('files', 'no_such_folder')
        self.assertEqual((response.get('error') or {}).get('code'), 404, response)

    async def test_a_repo_path_that_is_not_text_or_has_a_nul(self):
        # project_folder's own refusal: no test reached it (mutation testing, L-168).
        from mage_ai.api.errors import ApiError
        from mage_ai.api.utils import project_folder

        for value in (1, ['x'], {'a': 1}, 'a\x00b'):
            with self.subTest(value=value):
                with self.assertRaises(ApiError) as refused:
                    project_folder(value)
                self.assertEqual(refused.exception.code, 400)
