"""LazyFrames that are a stored file: linked instead of written again (F-05, F-24)."""
import gc
import os
import tempfile
from unittest import TestCase
from unittest.mock import patch

import polars as pl

from mage_ai.data_preparation.models.variable import Variable
from mage_ai.data_preparation.models.variables import table_files
from mage_ai.data_preparation.models.variables.constants import VariableType


class TableFilesTest(TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name

    def variable(self, block):
        return Variable('output_0', os.path.join(self.folder, 'pipelines', 'p'), block,
                        variable_type=VariableType.POLARS_DATAFRAME,
                        variables_dir=self.folder)

    def path(self, block):
        return os.path.join(self.variable(block).variable_path, 'data.parquet')

    def store(self, block, data):
        self.variable(block).write_data(data)

    def read(self, block):
        return self.variable(block).read_data()

    def test_an_input_returned_unchanged_is_linked(self):
        self.store('a', pl.LazyFrame({'x': [1, 2, 3]}))
        self.store('b', self.read('a'))
        self.assertTrue(os.path.samefile(self.path('a'), self.path('b')))
        self.assertIsInstance(self.read('b'), pl.LazyFrame)
        self.assertEqual(self.read('b').collect()['x'].to_list(), [1, 2, 3])

    def test_a_changed_input_is_written(self):
        self.store('a', pl.LazyFrame({'x': [1, 2, 3]}))
        self.store('b', self.read('a').filter(pl.col('x') > 1))
        self.assertFalse(os.path.samefile(self.path('a'), self.path('b')))
        self.assertEqual(self.read('b').collect()['x'].to_list(), [2, 3])

    def test_a_later_run_of_either_block_leaves_the_other_alone(self):
        self.store('a', pl.LazyFrame({'x': [1]}))
        self.store('b', self.read('a'))
        self.store('a', pl.LazyFrame({'x': [2]}))
        self.assertEqual(self.read('b').collect()['x'].to_list(), [1])
        self.store('b', self.read('a'))
        self.store('b', pl.DataFrame({'x': [3]}))
        self.assertEqual(self.read('a').collect()['x'].to_list(), [2])

    def test_a_block_that_returns_its_own_last_output(self):
        self.store('a', pl.LazyFrame({'x': [1]}))
        self.store('a', self.read('a'))
        self.assertEqual(self.read('a').collect()['x'].to_list(), [1])

    def test_a_disk_without_links_gets_a_copy(self):
        self.store('a', pl.LazyFrame({'x': [1]}))
        with patch('os.link', side_effect=OSError('not supported')):
            self.store('b', self.read('a'))
        self.assertFalse(os.path.samefile(self.path('a'), self.path('b')))
        self.assertEqual(self.read('b').collect()['x'].to_list(), [1])

    def test_an_eager_table_is_a_dataframe_to_the_blocks_that_read_it(self):
        path = os.path.join(self.folder, 'written.parquet')
        pl.DataFrame({'x': [1, 2]}).write_parquet(path)
        self.store('a', table_files.scan(path, eager=True))
        self.assertIsInstance(self.read('a'), pl.DataFrame)

    def test_the_folder_stays_until_the_last_frame_that_reads_it_is_gone(self):
        folder = tempfile.mkdtemp(dir=self.folder)
        frames = []
        for name in 'ab':
            path = os.path.join(folder, f'{name}.parquet')
            pl.DataFrame({'x': [1]}).write_parquet(path)
            frames.append(table_files.scan(path, eager=True))
        self.assertTrue(table_files.keep_folder(folder, [*frames, None, {'a': 1}]))
        frames.pop()
        gc.collect()
        self.assertTrue(os.path.isdir(folder))
        frames.pop()
        gc.collect()
        self.assertFalse(os.path.isdir(folder))
        self.assertFalse(table_files.keep_folder(folder, [pl.DataFrame({'x': [1]})]))
