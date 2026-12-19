"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE, and every export but the first failed with "Table ... already exists"
(L-222, as for MySQL).
"""
import threading

import pandas as pd

from mage_ai.io.clickhouse import ClickHouse

EXPORTS = 8


def test_exports_that_create_one_table_at_once_all_write(
    ch, clickhouse_settings, clickhouse_database,
):
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = ClickHouse(database=clickhouse_database, verbose=False, **clickhouse_settings)
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(30)
            client.export(frame, table_name='made_at_once', if_exists='append', index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    assert errors == []
    rows = ch.query('SELECT id FROM made_at_once ORDER BY id').result_rows
    assert [row[0] for row in rows] == list(range(EXPORTS))
