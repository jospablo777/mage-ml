"""
The Delta Lake block templates run as made, with the deltalake the project locks (1.x).

The exporter passed overwrite_schema, which deltalake 1.0 removed (I-642).
"""
import importlib.util
import re
import tempfile
import unittest

import pandas as pd

from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.data_preparation.templates.template import fetch_template_source


def _run(block_type: BlockType, template_path: str, uri: str, *args):
    source = fetch_template_source(block_type, {'template_path': template_path})
    # The template's placeholders, pointed at a local folder.
    source = re.sub(r"uri = '[^']*'", f'uri = {uri!r}', source)
    source = re.sub(r'storage_options = \{[^}]*\}', 'storage_options = {}', source)
    names = {'data_exporter': lambda f: f, 'data_loader': lambda f: f, 'test': lambda f: f}
    exec(compile(source, template_path, 'exec'), names)
    function = names['export_data' if block_type == BlockType.DATA_EXPORTER else 'load_table']
    return function(*args)


@unittest.skipUnless(importlib.util.find_spec('deltalake'), 'deltalake is not installed')
class DeltaLakeTemplatesTest(unittest.TestCase):
    def test_exported_rows_are_loaded_back(self):
        with tempfile.TemporaryDirectory() as folder:
            uri = f'{folder}/events'
            for source in ['s3', 'gcs', 'azure_blob_storage']:
                _run(
                    BlockType.DATA_EXPORTER,
                    f'data_exporters/deltalake/{source}.py',
                    uri,
                    pd.DataFrame({'id': [len(source)], 'source': [source]}),
                )
            for source in ['s3', 'gcs', 'azure_blob_storage']:
                df = _run(BlockType.DATA_LOADER, f'data_loaders/deltalake/{source}.py', uri)
                self.assertEqual(
                    sorted(df['source']), ['azure_blob_storage', 'gcs', 's3'],
                )
