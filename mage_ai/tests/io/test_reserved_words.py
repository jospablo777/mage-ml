"""
I-1066: export() renamed columns on a SQL reserved-word list (day, date, name, value) to
_day and so on, though DuckDB and PostgreSQL quote every name; SQL blocks' upstream tables
kept day, so one frame gave day in one table and _day in another. They keep the name now,
and an append into a table made before still finds its _day column.
"""
import unittest

import pandas as pd

from mage_ai.io.duckdb import DuckDB

FRAME = pd.DataFrame({'day': ['2026-01-01'], 'name': ['a'], 'orders': [3]})


class ReservedWordsTest(unittest.TestCase):
    def setUp(self):
        self.client = DuckDB(database=':memory:', verbose=False)
        self.addCleanup(self.client.close)

    def columns(self, table):
        return [row[0] for row in self.client.conn.execute(
            f'SELECT column_name FROM information_schema.columns '
            f"WHERE table_name = '{table}' ORDER BY ordinal_position").fetchall()]

    def test_a_new_table_keeps_reserved_words_as_they_are(self):
        self.client.export(FRAME, 'main', 'daily', verbose=False)
        self.assertEqual(self.columns('daily'), ['day', 'name', 'orders'])

    def test_an_append_finds_the_prefixed_column_of_an_older_table(self):
        self.client.execute('CREATE TABLE old_daily (_day VARCHAR, _name VARCHAR, orders BIGINT)')
        self.client.export(FRAME, 'main', 'old_daily', if_exists='append', verbose=False)
        self.assertEqual(
            self.client.conn.execute('SELECT _day, _name, orders FROM old_daily').fetchall(),
            [('2026-01-01', 'a', 3)],
        )

    def test_the_prefix_can_still_be_asked_for(self):
        self.client.export(FRAME, 'main', 'prefixed', allow_reserved_words=False, verbose=False)
        self.assertEqual(self.columns('prefixed'), ['_day', '_name', 'orders'])
