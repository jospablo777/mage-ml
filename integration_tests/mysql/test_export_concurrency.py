"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE; MySQL commits DDL at once, so every export but the first failed with
"1050 (42S01): Table ... already exists" (L-222). Eight exports at once failed seven times
in every round of twenty.
"""
import threading

import pandas as pd

from mage_ai.io.mysql import MySQL

EXPORTS = 8


def test_exports_that_create_one_table_at_once_all_write(my, mysql_settings, mysql_database):
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = MySQL(database=mysql_database, verbose=False, **mysql_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(30)
            client.export(frame, None, 'made_at_once', if_exists='append', index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {error}')
        finally:
            client.close()

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    assert errors == []
    with my.cursor() as cursor:
        cursor.execute('SELECT id FROM made_at_once ORDER BY id')
        assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))
