"""DuckDB.export of a LazyFrame streams its rows (F-03), with the types a collected frame gives."""
import os
import tempfile
from datetime import datetime, timedelta
from decimal import Decimal
from unittest import TestCase
from unittest.mock import patch

import polars as pl

from mage_ai.io import duckdb as mage_duckdb
from mage_ai.io.duckdb import DuckDB


class LazyExportTest(TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = DuckDB(database=os.path.join(folder.name, 't.duckdb'), schema='main')
        self.db.open()
        self.addCleanup(self.db.close)

    def rows(self, sql):
        return self.db.conn.execute(sql).fetchall()

    def test_the_query_is_not_collected_and_rows_keep_their_order(self):
        size = 3 * mage_duckdb.ROW_GROUP_ROWS + 7
        frame = pl.LazyFrame({'n': range(size)}).with_columns(big=pl.col('n') * 2)
        with patch.object(pl.LazyFrame, 'collect', side_effect=AssertionError('collected')):
            self.db.export(frame, table_name='t', verbose=False)
        self.assertEqual(self.rows('SELECT count(*), sum(big) FROM t'),
                         [(size, size * (size - 1))])
        self.assertEqual(self.rows('SELECT count(*) FROM (SELECT n, row_number() OVER () - 1 '
                                   'AS place FROM t) WHERE n <> place'), [(0,)])

    def test_types_are_those_of_a_collected_frame(self):
        frame = pl.DataFrame({
            'at': [datetime(2024, 1, 1, 1, 2, 3, 4000), None],
            'zoned': [datetime(2024, 1, 1), None],
            'span': [timedelta(days=1, microseconds=5), None], 'wide': [2 ** 100, None],
            'kind': ['a', None], 'level': ['low', None], 'price': [Decimal('1.25'), None],
            'nested': [{'a': [1]}, None], 'small': [1, None], 'day': ['x', 'y'],
        }, schema_overrides={
            'at': pl.Datetime('ms'), 'zoned': pl.Datetime('us', 'America/Lima'),
            'wide': pl.Int128, 'kind': pl.Categorical, 'level': pl.Enum(['low', 'high']),
            'price': pl.Decimal(10, 2), 'small': pl.UInt8,
        })
        for name, rows in dict(full=frame, empty=frame.head(0)).items():
            with self.subTest(name):
                self.db.export(rows, table_name='eager', verbose=False,
                               drop_table_on_replace=True)
                self.db.export(rows.lazy(), table_name='lazy', verbose=False,
                               drop_table_on_replace=True)
                self.assertEqual(self.rows('DESCRIBE eager'), self.rows('DESCRIBE lazy'))
                self.assertEqual(self.rows('SELECT * FROM eager'), self.rows('SELECT * FROM lazy'))
                self.assertEqual(len(self.rows('SELECT * FROM lazy')), rows.height)

    def test_a_query_that_fails_leaves_the_table_as_it_was_and_says_why(self):
        self.db.export(pl.DataFrame({'n': [1]}), table_name='t', verbose=False)

        def broken(part):
            raise ValueError('row 7 is damaged')

        frame = pl.LazyFrame({'n': [2]}).map_batches(broken, schema={'n': pl.Int64})
        with self.assertRaisesRegex(Exception, 'row 7 is damaged'):
            self.db.export(frame, table_name='t', verbose=False)
        self.assertEqual(self.rows('SELECT * FROM t'), [(1,)])

    def test_a_key_still_updates(self):
        self.db.export(pl.DataFrame({'id': [1, 2], 'v': [1, 1]}), table_name='t', verbose=False,
                       unique_constraints=['id'])
        self.db.export(pl.LazyFrame({'id': [2, 3], 'v': [9, 9]}), table_name='t', verbose=False,
                       if_exists='append', unique_constraints=['id'],
                       unique_conflict_method='UPDATE')
        self.assertEqual(self.rows('SELECT * FROM t ORDER BY id'), [(1, 1), (2, 9), (3, 9)])
