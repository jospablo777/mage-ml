"""What MySQL's exporter hands to the driver."""
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
from mysql.connector import errorcode
from mysql.connector.errors import InternalError

from mage_ai.io.mysql import MySQL


class FakeCursor:
    def __init__(self):
        self.statements = []

    def executemany(self, sql, values):
        self.statements.append((sql, list(values)))


class InfiniteValuesTest(unittest.TestCase):
    def setUp(self):
        self.loader = MySQL(database='z', host='db.internal', password='p', user='u',
                            verbose=False)

    def upload(self, frame):
        cursor = FakeCursor()
        self.loader.upload_dataframe(
            cursor, frame, db_dtypes=['DOUBLE'] * len(frame.columns),
            dtypes=[str(t) for t in frame.dtypes], full_table_name='z.t',
        )
        return cursor

    def test_an_infinite_value_is_refused_with_its_column(self):
        # MySQL stores no infinity. The driver wrote inf into the statement as a bare word,
        # and MySQL answered "Unknown column 'inf' in 'field list'".
        frame = pd.DataFrame({'id': [1, 2], 'ratio': [1.5, np.inf]})
        with self.assertRaisesRegex(ValueError, r'ratio.*infinit'):
            self.upload(frame)
        frame = pd.DataFrame({'id': [1], 'ratio': pd.array([-np.inf], dtype='Float64')})
        with self.assertRaisesRegex(ValueError, 'ratio'):
            self.upload(frame)

    def test_nan_is_written_as_null(self):
        cursor = self.upload(pd.DataFrame({'id': [1, 2], 'ratio': [1.5, np.nan]}))
        (_, values), = cursor.statements
        self.assertEqual([row[1] for row in values], [1.5, None])


class DeadlockedCursor:
    """A cursor whose first CREATE TABLE MySQL ends as a deadlock victim."""

    def __init__(self, deadlocks):
        self.deadlocks = deadlocks
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        if sql.startswith('CREATE TABLE') and self.deadlocks:
            self.deadlocks -= 1
            raise InternalError(
                msg='Deadlock found when trying to get lock; try restarting transaction',
                errno=errorcode.ER_LOCK_DEADLOCK, sqlstate='40001')
        self.statements.append(sql)

    def executemany(self, sql, values):
        self.statements.append(sql)


class CreateDeadlockTest(unittest.TestCase):
    """
    Exports that create one table at once each run CREATE TABLE IF NOT EXISTS (L-222).
    MySQL 8.4 ends some of those creates with "1213: Deadlock found" (3 rounds in 300 of
    16 at once), which failed the export.
    """

    def export(self, deadlocks):
        loader = MySQL(database='z', host='db.internal', password='p', user='u',
                       verbose=False)
        cursor = DeadlockedCursor(deadlocks)
        connection = MagicMock()
        connection.cursor.return_value = cursor
        loader._ctx = connection
        with patch.object(MySQL, 'table_exists', return_value=False), \
                patch('mage_ai.io.mysql.time.sleep'):
            loader.export(pd.DataFrame({'id': [1]}), None, 't', if_exists='append',
                          index=False)
        return cursor, connection

    def test_a_create_that_deadlocks_runs_again(self):
        cursor, connection = self.export(deadlocks=2)
        self.assertTrue(cursor.statements[0].startswith('CREATE TABLE IF NOT EXISTS'))
        self.assertTrue(cursor.statements[1].startswith('INSERT INTO'))
        connection.commit.assert_called_once()

    def test_a_create_that_keeps_deadlocking_fails(self):
        with self.assertRaisesRegex(InternalError, 'Deadlock'):
            self.export(deadlocks=5)
