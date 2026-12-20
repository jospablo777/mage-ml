"""
A pipeline uuid names a folder under the project's pipelines/. One decoded once more than the
API checked (..%252F) reached a folder outside the project: pipeline_interactions read and
parsed its interactions.yaml (L-289).
"""
import os

from mage_ai.data_preparation.models.errors import PipelineNotFoundError
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase


class PipelineUuidFolderTest(DBTestCase):
    def test_a_uuid_that_leaves_the_pipelines_folder_is_not_a_pipeline(self):
        outside = os.path.join(os.path.dirname(self.repo_path), 'outside')
        os.makedirs(outside, exist_ok=True)
        with open(os.path.join(outside, 'metadata.yaml'), 'w') as file:
            file.write('blocks: []\nname: outside\nuuid: outside\ntype: python\n')
        for uuid in ('../../outside', outside, '..\\..\\outside', 'a/../../../outside'):
            with self.subTest(uuid=uuid):
                with self.assertRaises(PipelineNotFoundError):
                    Pipeline.get(uuid, repo_path=self.repo_path)

    def test_a_pipeline_of_the_project_is_found(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        self.assertEqual(Pipeline.get(pipeline.uuid, repo_path=self.repo_path).uuid,
                         pipeline.uuid)
