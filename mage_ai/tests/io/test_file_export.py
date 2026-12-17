import gzip
import json
import os
import tempfile
from unittest.mock import patch

import pandas as pd
import polars as pl
import pyarrow.parquet as pq

from mage_ai.io.file import FileIO
from mage_ai.tests.base_test import TestCase

MICROSECONDS = pd.Timestamp('2024-01-01 12:00:00.123456')


class FileExportTest(TestCase):
    def path(self, name: str) -> str:
        return os.path.join(tempfile.mkdtemp(), name)

    def test_parquet_keeps_microseconds(self):
        """The default coerced timestamps to milliseconds, which dropped .000456."""
        path = self.path('out.parquet')

        FileIO(verbose=False).export(pd.DataFrame({'at': [MICROSECONDS]}), path)

        self.assertEqual(pq.read_table(path).column('at').to_pylist()[0], MICROSECONDS)

    def test_json_writes_iso_dates(self):
        """Epoch milliseconds, the old default, raise a FutureWarning in pandas 3."""
        path = self.path('out.json')

        FileIO(verbose=False).export(pd.DataFrame({'at': [MICROSECONDS]}), path)

        with open(path) as f:
            self.assertEqual(json.load(f)['at']['0'], '2024-01-01T12:00:00.123456')

    def test_polars_frame_to_xml(self):
        """Polars has no write_xml, so this raised AttributeError."""
        path = self.path('out.xml')

        FileIO(verbose=False).export(pl.DataFrame({'id': [1, 2]}), path)

        with open(path) as f:
            self.assertIn('<id>2</id>', f.read())

    def test_a_first_write_makes_its_folder(self):
        """A write into a folder that was not there failed: "Cannot save file into a
        non-existent directory". R's write_file and Rust's Storage make it."""
        path = os.path.join(tempfile.mkdtemp(), 'output', 'day=2026-01-31', 'orders.parquet')

        FileIO(verbose=False).export(pl.DataFrame({'id': [1, 2]}), path)

        self.assertEqual(pl.read_parquet(path)['id'].to_list(), [1, 2])
        self.assertEqual(os.listdir(os.path.dirname(path)), ['orders.parquet'])

    def test_failed_write_keeps_the_previous_file(self):
        """The writer wrote to the target, so a failure left half a file in its place."""
        path = self.path('out.csv')
        FileIO(verbose=False).export(pd.DataFrame({'id': [1, 2]}), path)

        def half_then_fail(df, path_or_buf, **kwargs):
            with open(path_or_buf, 'w') as f:
                f.write('id\n3')
            raise OSError('disk full')

        with patch.object(pd.DataFrame, 'to_csv', half_then_fail):
            with self.assertRaises(OSError):
                FileIO(verbose=False).export(pd.DataFrame({'id': [3, 4]}), path)

        self.assertEqual(
            pd.read_csv(path)['id'].tolist(), [1, 2], 'the previous file must be unchanged'
        )
        self.assertEqual(
            os.listdir(os.path.dirname(path)), ['out.csv'], 'no temporary file may be left'
        )

    def test_compression_follows_the_real_suffix(self):
        """The temporary file must keep .gz at the end, or pandas writes plain text."""
        path = self.path('out.csv.gz')

        FileIO(verbose=False).export(pd.DataFrame({'id': [1]}), path, format='csv')

        with gzip.open(path, 'rt') as f:
            self.assertEqual(f.read().split(), ['id', '1'], 'the file must be gzip')


class FileDirectoriesLoadTest(TestCase):
    def directory(self) -> str:
        directory = tempfile.mkdtemp()
        pd.DataFrame({'id': [1, 2]}).to_csv(os.path.join(directory, 'a.csv'), index=False)
        pd.DataFrame({'id': [3]}).to_parquet(os.path.join(directory, 'b.parquet'))
        open(os.path.join(directory, '_SUCCESS'), 'w').close()
        open(os.path.join(directory, '.part-0.crc'), 'w').close()
        return directory

    def test_each_file_is_read_in_its_own_format(self):
        """The first file's format was used for every file (upstream #6160)."""
        df = FileIO(verbose=False).load(file_directories=[self.directory()])

        self.assertEqual(df['id'].tolist(), [1, 2, 3])

    def test_polars_frames_are_concatenated_with_polars(self):
        df = FileIO(verbose=False).load(file_directories=[self.directory()], polars=True)

        self.assertIsInstance(df, pl.DataFrame)
        self.assertEqual(df['id'].to_list(), [1, 2, 3])

    def test_an_unknown_file_is_named(self):
        directory = self.directory()
        open(os.path.join(directory, 'notes.txt'), 'w').close()

        with self.assertRaisesRegex(ValueError, 'notes.txt'):
            FileIO(verbose=False).load(file_directories=[directory])

    def test_an_empty_directory_says_so(self):
        with self.assertRaisesRegex(FileNotFoundError, 'No data files'):
            FileIO(verbose=False).load(file_directories=[tempfile.mkdtemp()])
