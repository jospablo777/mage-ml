"""
I-1065: DuckDB settings (memory_limit, threads, s3_endpoint, s3_url_style, ...) could be
SET only inside a raw SQL block, for that block's connection. A profile's DUCKDB_SETTINGS
map is set on every MageML DuckDB connection: Python, SQL blocks, R and Rust.
"""
import os
import tempfile
import unittest

import yaml

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.duckdb import DuckDB, settings_statements


class DuckDBSettingsTest(unittest.TestCase):
    def test_a_profile_sets_them_on_the_connection(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'io_config.yaml')
            with open(path, 'w', encoding='utf-8') as file:
                yaml.safe_dump({'default': {
                    'DUCKDB_DATABASE': ':memory:',
                    'DUCKDB_SETTINGS': {'threads': 3, 's3_url_style': 'path'},
                }}, file)
            loader = DuckDB.with_config(ConfigFileLoader(path, 'default'))
            try:
                threads, style = loader.conn.execute(
                    "SELECT current_setting('threads'), current_setting('s3_url_style')",
                ).fetchone()
            finally:
                loader.close()
        self.assertEqual((int(threads), style), (3, 'path'))

    def test_values_are_quoted_and_json_text_is_read(self):
        self.assertEqual(
            settings_statements({'memory_limit': '1GB', 'preserve_insertion_order': False,
                                 'x_y': "it's"}),
            ["SET memory_limit = '1GB'", 'SET preserve_insertion_order = false',
             "SET x_y = 'it''s'"],
        )
        self.assertEqual(settings_statements('{"threads": 4}'), ['SET threads = 4'])
        self.assertEqual(settings_statements(None), [])

    def test_credentials_and_unknown_names_are_refused(self):
        with self.assertRaisesRegex(ValueError, 'credential'):
            settings_statements({'s3_secret_access_key': 'x'})
        # Its AccountKey is the storage account's key (L-243).
        with self.assertRaisesRegex(ValueError, 'credential'):
            settings_statements(
                {'azure_storage_connection_string': 'AccountName=a;AccountKey=k'})
        with self.assertRaisesRegex(ValueError, 'not a DuckDB setting'):
            settings_statements({'threads; DROP TABLE t': 1})
        with self.assertRaisesRegex(ValueError, 'map'):
            settings_statements(['threads'])
