"""What MySQL's exporter hands to the driver."""
import unittest

import numpy as np
import pandas as pd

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
