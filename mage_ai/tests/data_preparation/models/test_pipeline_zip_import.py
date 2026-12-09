import io
import os
import zipfile

import yaml

from mage_ai.data_preparation.models.errors import InvalidPipelineZipError
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import TestCase


def pipeline_zip(pipeline_uuid: str, block_uuid: str, block_path: str, *extra: str) -> bytes:
    """A pipeline export: its metadata.yaml and one data loader at block_path in the zip."""
    config = dict(
        uuid=pipeline_uuid, name=pipeline_uuid, type='python',
        blocks=[dict(
            uuid=block_uuid, name=block_uuid, type='data_loader', language='python',
            upstream_blocks=[], downstream_blocks=[], configuration={},
        )],
    )
    content = io.BytesIO()
    with zipfile.ZipFile(content, 'w') as archive:
        archive.writestr('export/pipelines/shop_orders/metadata.yaml', yaml.dump(config))
        archive.writestr(f'export/{block_path}', 'print("orders")\n')
        for path in extra:
            archive.writestr(f'export/{path}', '')
    return content.getvalue()


class PipelineZipImportTest(TestCase):
    def outside(self):
        parent = os.path.dirname(os.path.realpath(self.repo_path))
        return {
            os.path.join(root, name)
            for root, _, files in os.walk(parent)
            for name in files
            if not os.path.realpath(os.path.join(root, name)).startswith(
                os.path.realpath(self.repo_path) + os.sep)
        }

    def test_a_pipeline_export_imports_into_the_project(self):
        content = pipeline_zip('shop_orders', 'load_orders', 'data_loaders/load_orders.py')
        _, config = Pipeline.import_from_zip(content, overwrite=True)
        self.assertEqual(config['uuid'], 'shop_orders')
        with open(os.path.join(self.repo_path, 'data_loaders', 'load_orders.py')) as file:
            self.assertEqual(file.read(), 'print("orders")\n')

    def test_a_pipeline_uuid_that_leaves_the_project_is_refused(self):
        before = self.outside()
        content = pipeline_zip('../../escaped_pipeline', 'load_orders',
                               'data_loaders/load_orders.py')
        with self.assertRaises(InvalidPipelineZipError):
            Pipeline.import_from_zip(content, overwrite=True)
        self.assertEqual(self.outside(), before)

    def test_a_block_uuid_that_leaves_the_project_is_refused(self):
        # The block's file is looked up under every folder of the zip, so a nested folder
        # makes `../` land on a file the zip carries.
        before = self.outside()
        content = pipeline_zip(
            'shop_orders_2', '../../../escaped_block',
            'data_loaders/x/escaped_block.py', 'data_loaders/x/a/b/c/keep.txt',
        )
        with self.assertRaises(InvalidPipelineZipError):
            Pipeline.import_from_zip(content, overwrite=True)
        self.assertEqual(self.outside(), before)
