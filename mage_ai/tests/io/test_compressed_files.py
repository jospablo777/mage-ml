"""
I-1079: FileIO, S3 and GCS could not tell the format of out.csv.gz or out.json.gz
("ValueError: extension gz"), and S3 and GCS read and write through buffers, where pandas
infers no compression from a name. Polars frames were written plain to a .gz name.
"""
import gzip
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import polars as pl

from mage_ai.io import base
from mage_ai.io.base import BaseFile, FileFormat, compression_of
from mage_ai.io.file import FileIO

FRAME = pd.DataFrame({'id': [1, 2, 3], 'name': ['a', 'b', 'c']})


class Buffered(BaseFile):
    """A client that reads and writes through buffers, as S3, GCS and Azure do."""

    def load(self, *args, **kwargs):
        pass

    def export(self, *args, **kwargs):
        pass

    def exists(self, *args, **kwargs):
        return False


class CompressedFilesTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)

    def path(self, name):
        return str(Path(self.folder.name, name))

    def test_the_format_is_the_extension_before_the_compression(self):
        client = FileIO(verbose=False)
        self.assertEqual(client._get_file_format('out.csv.gz'), FileFormat.CSV)
        self.assertEqual(client._get_file_format('s3://b/day=1/out.json.bz2'), FileFormat.JSON)
        self.assertEqual(client._get_file_format('out.parquet'), FileFormat.PARQUET)
        self.assertEqual(compression_of('out.csv.gz'), 'gzip')
        self.assertIsNone(compression_of('out.csv'))

    def test_local_files_round_trip_in_each_compression(self):
        client = FileIO(verbose=False)
        for name in ('out.csv.gz', 'out.json.gz', 'out.csv.bz2', 'out.csv.xz'):
            with self.subTest(name=name):
                client.export(FRAME, self.path(name))
                pd.testing.assert_frame_equal(client.load(self.path(name)), FRAME)

    def test_a_polars_frame_is_written_compressed(self):
        client = FileIO(verbose=False)
        client.export(pl.from_pandas(FRAME), self.path('out.csv.gz'))
        with gzip.open(self.path('out.csv.gz'), 'rt') as file:
            self.assertEqual(file.readline().strip(), 'id,name')
        loaded = client.load(self.path('out.csv.gz'), polars=True)
        self.assertEqual(loaded.to_dicts()[0], {'id': 1, 'name': 'a'})

    def test_buffers_are_compressed_and_read_back(self):
        client = Buffered(verbose=False)
        buffer = io.BytesIO()
        client._write(FRAME, FileFormat.CSV, buffer, compressed='gzip')
        self.assertEqual(buffer.getvalue()[:2], b'\x1f\x8b', 'not gzip')
        buffer.seek(0)
        frame = client._read(buffer, FileFormat.CSV, compressed='gzip')
        pd.testing.assert_frame_equal(frame, FRAME)

    def test_a_compression_the_caller_gives_is_left_to_pandas(self):
        client = FileIO(verbose=False)
        client.export(FRAME, self.path('plain.csv'), compression='gzip')
        with gzip.open(self.path('plain.csv'), 'rt') as file:
            self.assertEqual(file.readline().strip(), 'id,name')

    def test_hdf5_is_not_compressed_by_name(self):
        with self.assertRaisesRegex(ValueError, 'HDF5'):
            Buffered(verbose=False)._write(
                FRAME, FileFormat.HDF5, io.BytesIO(), compressed='gzip')

    def two_frames(self, zstd):
        """A .zst file of two frames, as `cat a.zst b.zst` or a writer that flushes makes."""
        compress = getattr(zstd, 'compress', None) or zstd.ZstdCompressor().compress
        return compress(b'id,name\n1,a\n') + compress(b'2,b\n3,c\n')

    def test_every_zstd_frame_is_read_with_zstandard(self):
        # L-220: zstandard's decompressobj stopped at its first frame; rows were lost.
        import zstandard

        with patch.object(base, '_zstd', return_value=zstandard):
            data = base.decompress(self.two_frames(zstandard), 'zstd')
            self.assertEqual(data, b'id,name\n1,a\n2,b\n3,c\n')
            Path(self.path('out.csv.zst')).write_bytes(self.two_frames(zstandard))
            frame = FileIO(verbose=False).load(self.path('out.csv.zst'))
        pd.testing.assert_frame_equal(frame, FRAME)

    def test_every_zstd_frame_is_read_with_this_python(self):
        zstd = base._zstd()
        self.assertEqual(base.decompress(self.two_frames(zstd), 'zstd'),
                         b'id,name\n1,a\n2,b\n3,c\n')

    def test_pandas_streams_a_local_compressed_file(self):
        # Read whole before decompressing, a large .csv.gz needed its size again in memory.
        client = FileIO(verbose=False)
        with patch.object(base, 'read_bytes', side_effect=AssertionError('read whole')):
            client.export(FRAME, self.path('out.csv.gz'))
            frame = client.load(self.path('out.csv.gz'))
        pd.testing.assert_frame_equal(frame, FRAME)
        with gzip.open(self.path('out.csv.gz'), 'rt') as file:
            self.assertEqual(file.readline().strip(), 'id,name')
