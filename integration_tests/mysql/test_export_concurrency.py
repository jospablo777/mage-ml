"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE; MySQL commits DDL at once, so every export but the first failed with
"1050 (42S01): Table ... already exists" (L-222). Eight exports at once failed seven times
in every round of twenty.
"""
import re
import threading

import pandas as pd

from mage_ai.io.mysql import MySQL

EXPORTS = 8


def exports_at_once(my, mysql_settings, mysql_database, if_exists, table):
    """EXPORTS exports into table at once, with if_exists; their errors."""
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = MySQL(database=mysql_database, verbose=False, **mysql_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(30)
            client.export(frame, None, table, if_exists=if_exists, index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {error}')
        finally:
            client.close()

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    return errors


def test_exports_that_create_one_table_at_once_all_write(my, mysql_settings, mysql_database):
    errors = exports_at_once(my, mysql_settings, mysql_database, 'append', 'made_at_once')
    assert errors == []
    with my.cursor() as cursor:
        cursor.execute('SELECT id FROM made_at_once ORDER BY id')
        assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))


def test_fail_exports_that_create_one_table_at_once_write_once(my, mysql_settings, mysql_database):
    """With if_exists='fail', one export creates the table and every other one fails:
    a create that skipped an existing table let them all write (I-1110)."""
    errors = exports_at_once(my, mysql_settings, mysql_database, 'fail', 'made_once')
    assert len(errors) == EXPORTS - 1, errors
    assert all(re.search('already|exist', e, re.IGNORECASE) for e in errors), errors
    with my.cursor() as cursor:
        cursor.execute('SELECT id FROM made_once')
        rows = cursor.fetchall()
    assert len(rows) == 1, rows
