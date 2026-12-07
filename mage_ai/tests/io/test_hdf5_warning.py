"""G4 (I-624): a crafted HDF5 file runs code when PyTables reads it, with no fixed release;
every HDF5 read says so in the block's output, and reads the file as before."""
import contextlib
import io
import os
import tempfile
import unittest

import pandas as pd

from mage_ai.io.base import HDF5_WARNING
from mage_ai.io.file import FileIO


class Hdf5WarningTest(unittest.TestCase):
    def test_an_hdf5_read_warns_and_returns_the_frame(self):
        try:
            import tables  # noqa: F401
        except ImportError:
            self.skipTest('the hdf5 extra is not installed')
        folder = tempfile.mkdtemp()
        path = os.path.join(folder, 'frame.hdf5')
        self.addCleanup(lambda: (os.remove(path), os.rmdir(folder)))
        frame = pd.DataFrame({'a': [1, 2], 'b': ['x', 'y']})
        frame.to_hdf(path, key='frame')

        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            loaded = FileIO(verbose=False).load(path)
        pd.testing.assert_frame_equal(loaded.reset_index(drop=True), frame)
        self.assertIn(HDF5_WARNING, printed.getvalue())
        self.assertIn('GHSA-3r7g-mq96-7hhc', HDF5_WARNING)

    def test_other_formats_do_not_warn(self):
        folder = tempfile.mkdtemp()
        path = os.path.join(folder, 'frame.csv')
        self.addCleanup(lambda: (os.remove(path), os.rmdir(folder)))
        pd.DataFrame({'a': [1]}).to_csv(path, index=False)
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            FileIO(verbose=False).load(path)
        self.assertNotIn('HDF5', printed.getvalue())
