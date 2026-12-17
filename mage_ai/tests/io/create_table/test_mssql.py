import pandas as pd

from mage_ai.io.export_utils import infer_dtypes
from mage_ai.io.mssql import MSSQL
from mage_ai.tests.base_test import DBTestCase


class TestTableMsSQL(DBTestCase):
    def test_table_MsSQL(self):
        mssql = MSSQL('test', 'test', 'test', 'test', '123')
        df = pd.DataFrame({'varchar_time': '2002-01-01 00:00:00',
                           'datetime_time': '2002-01-02 00:00:00'}, index=[0])
        dtypes = infer_dtypes(df)
        db_dtypes = {col: mssql.get_type(df[col], dtypes[col]) for col in dtypes}
        unique_constraints = None
        overwrite_types = {'datetime_time': "TIMESTAMP"}
        schema_name = 'Test'
        table_name = 'Test'

        query = mssql.build_create_table_command(
            db_dtypes,
            schema_name,
            table_name,
            unique_constraints=unique_constraints,
            overwrite_types=overwrite_types,
        )
        self.assertEqual("IF OBJECT_ID(N'[Test].[Test]', N'U') IS NULL CREATE TABLE Test.Test (\"varchar_time\" nvarchar(max),\"datetime_time\" TIMESTAMP);", query) # noqa

    def test_columns_keep_their_values(self):
        import decimal

        mssql = MSSQL('test', 'test', 'test', 'test', '123')
        df = pd.DataFrame({
            'amount': [2.5, 0.125], 'label': ['x' * 300, 'ñ'], 'flag': [True, False],
            'doc': [{'a': 1}, None], 'exact': [decimal.Decimal('1.25'), decimal.Decimal('0.001')],
            'key': ['a', 'b'],
        })
        dtypes = infer_dtypes(df)
        db_dtypes = {col: mssql.get_type(df[col], dtypes[col]) for col in dtypes}
        self.assertEqual(db_dtypes, {
            'amount': 'float', 'label': 'nvarchar(max)', 'flag': 'bit', 'doc': 'nvarchar(max)',
            'exact': 'decimal(38, 3)', 'key': 'nvarchar(max)',
        })
        query = mssql.build_create_table_command(db_dtypes, 'dbo', 't', unique_constraints=['key'])
        self.assertIn('"key" nvarchar(450)', query)
        self.assertIn('"label" nvarchar(max)', query)
