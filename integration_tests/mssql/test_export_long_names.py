"""
Column names longer than 63 bytes. Babelfish keeps PostgreSQL's 63-byte names and describes
such a column by its first 63 bytes, so the export's first write failed with "Table ... has
no column" (L-241). SQL Server keeps 128 characters; the SQL Server job runs this there too.
"""
import pandas as pd

from mage_ai.io.mssql import MSSQL

LONG = 'Customer_Lifetime_Value_After_Discounts_And_Refunds_In_Local_Currency'
ACCENTED = 'é' * 40


def test_long_column_names_are_written_again_and_again(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    client = MSSQL(verbose=False, schema=schema, **mssql_settings)
    client.open()
    try:
        frame = pd.DataFrame({'id': [1, 2], LONG: [1.5, 2.5], ACCENTED: ['a', 'b']})
        for if_exists in ('replace', 'replace', 'append'):
            client.export(frame, schema, 'long_names', if_exists=if_exists, index=False)
    finally:
        client.close()

    cursor = connection.cursor()
    cursor.execute(
        f'SELECT COUNT(*), SUM([{LONG}]), MIN([{ACCENTED}]) FROM [{schema}].[long_names]')
    assert tuple(cursor.fetchone()) == (4, 8.0, 'a')
