"""
DuckDB 2 writes project database files in the storage format DuckDB 1.5 reads, the version
Rust blocks (the duckdb crate) and R blocks (rv's duckdb) run: a file in DuckDB 2's own
format failed every Rust and R block that opened it ("version number 69, but we can only
read versions between 64 and 68").
"""
import os
import tempfile
import unittest
from unittest.mock import patch

import duckdb

from mage_ai.io import duckdb as duckdb_io


class FileConfigTest(unittest.TestCase):
    def test_duckdb_2_writes_the_shared_format(self):
        with patch.object(duckdb_io.duckdb, '__version__', '2.0.1'), \
                patch.dict(os.environ, {}, clear=False):
            os.environ.pop(duckdb_io.STORAGE_VERSION_ENV, None)
            self.assertEqual(duckdb_io.file_config('shop.duckdb'),
                             {'storage_compatibility_version': 'v1.5.0'})

    def test_the_variable_and_the_caller_choose_another(self):
        with patch.object(duckdb_io.duckdb, '__version__', '2.0.1'):
            with patch.dict(os.environ, {duckdb_io.STORAGE_VERSION_ENV: 'latest'}):
                self.assertEqual(duckdb_io.file_config('shop.duckdb'),
                                 {'storage_compatibility_version': 'latest'})
            mine = {'storage_compatibility_version': 'v1.4.0'}
            self.assertEqual(duckdb_io.file_config('shop.duckdb', mine), mine)

    def test_duckdb_1_and_memory_databases_are_left_alone(self):
        with patch.object(duckdb_io.duckdb, '__version__', '1.5.6'):
            self.assertEqual(duckdb_io.file_config('shop.duckdb'), {})
        with patch.object(duckdb_io.duckdb, '__version__', '2.0.1'):
            self.assertEqual(duckdb_io.file_config(':memory:'), {})


class StorageVersionTest(unittest.TestCase):
    def test_a_file_mageml_opens_is_in_the_shared_format_on_duckdb_2(self):
        path = os.path.join(tempfile.mkdtemp(), 'shop.duckdb')
        connection = duckdb_io.connect_waiting_for_lock(path)
        try:
            connection.execute('CREATE TABLE t AS SELECT 1 AS a')
            version = connection.execute(
                "SELECT current_setting('storage_compatibility_version')").fetchall()[0][0]
        finally:
            connection.close()
        if int(duckdb.__version__.split('.')[0]) >= 2:
            self.assertEqual(version, duckdb_io.SHARED_STORAGE_VERSION)
