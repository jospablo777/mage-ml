"""
docs/guides/pipelines/explore-data-files.mdx as written: the page's block run in a fresh
project writes data/orders.csv, data/orders.parquet and data/stores.xlsx, and each opens as
a Column Atlas file source with what the page says (rows, columns and their types; the
CSV's size; the workbook's sheets).
"""
import json
import os
import shutil
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

from mage_ai.column_atlas import files
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.tests.apps.test_daily_sales_report_tutorial import code_blocks, commands
from mage_ai.tests.base_test import DBTestCase

PAGE = Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines' / \
    'explore-data-files.mdx'


class ExploreDataFilesTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from column_atlas_native import NativeTable

        text = PAGE.read_text()
        code = code_blocks(text)
        self.assertEqual(set(code), {'write_orders.py'})
        self.assertEqual(commands(text), ['mage start shop'])

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        shop = os.path.join(folder, 'shop')
        init_repo(shop)
        pipeline = Pipeline.create('export_orders', repo_path=shop)
        block = Block.create('write_orders', 'data_loader', shop, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(code['write_orders.py'][0])
        with patch('mage_ai.settings.repo.get_repo_path', return_value=shop), \
                patch.dict(os.environ, MAGE_REPO_PATH=shop):
            block.execute_sync()
        csv = Path(shop, 'data', 'orders.csv')
        self.assertTrue(csv.is_file())
        self.assertTrue(Path(shop, 'data', 'orders.parquet').is_file())
        # "about 2 MB"
        self.assertTrue(1.5 * 2 ** 20 < csv.stat().st_size < 2.6 * 2 ** 20)

        converter = files.Converter(Path(folder, 'cache'), budget_bytes=2 ** 30,
                                    timeout_seconds=120)
        deadline = time.monotonic() + 120
        while True:
            try:
                converted, note = converter.ready(str(csv), os.stat(csv))
                break
            except files.AtlasReading:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.2)
        self.assertIsNone(note)
        expected = {'order_id': 'Int64', 'store': 'String', 'amount': 'Float64',
                    'items': 'Int64', 'ordered_at': 'Datetime'}
        for path in (converted, str(Path(shop, 'data', 'orders.parquet'))):
            with self.subTest(path=os.path.basename(path)):
                metadata = json.loads(NativeTable(path).metadata())
                self.assertEqual(metadata['row_count'], 50_000)
                types = {c['name']: c['dtype'] for c in metadata['columns']}
                self.assertEqual(list(types), list(expected))
                for name, dtype in expected.items():
                    self.assertTrue(types[name].startswith(dtype), (name, types[name]))

        # 4. The workbook: its first sheet, named with the others.
        workbook = Path(shop, 'data', 'stores.xlsx')
        while True:
            try:
                converted, note = converter.ready(str(workbook), os.stat(workbook))
                break
            except files.AtlasReading:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.2)
        self.assertEqual(note, 'Sheet east, the first of 4 (east, north, south, west)')
        metadata = json.loads(NativeTable(converted).metadata())
        self.assertEqual(metadata['row_count'], 1_000)
        types = {c['name']: c['dtype'] for c in metadata['columns']}
        self.assertEqual(list(types), list(expected))
        for name, dtype in expected.items():
            self.assertTrue(types[name].startswith(dtype), (name, types[name]))
