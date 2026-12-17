"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE, and every export but the first failed because the table already existed
(L-222, as for MySQL and ClickHouse). Run on Babelfish; the SQL Server job runs it on
Microsoft's engine too.
"""
import threading

import pandas as pd

from mage_ai.io.mssql import MSSQL

EXPORTS = 8


def test_exports_that_create_one_table_at_once_all_write(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = MSSQL(verbose=False, schema=schema, **mssql_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(30)
            client.export(frame, schema, 'made_at_once', if_exists='append', index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')
        finally:
            client.close()

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    assert errors == []
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT id FROM {schema}.made_at_once ORDER BY id')
        assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))
