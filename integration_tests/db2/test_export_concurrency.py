"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE, and every export but the first failed because the table already existed
(L-222, as for MySQL, ClickHouse and SQL Server).
"""
import threading

import pandas as pd

EXPORTS = 8


def test_exports_that_create_one_table_at_once_all_write(db2_settings, db2_schema):
    from mage_ai.io.db2 import Db2

    schema, connection = db2_schema
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        try:
            with Db2(**db2_settings, schema=schema, verbose=False) as client:
                frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
                barrier.wait(60)
                client.export(frame, schema, 'made_at_once', if_exists='append', index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(180)

    assert errors == []
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT id FROM {schema}.made_at_once ORDER BY id')
        assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))
