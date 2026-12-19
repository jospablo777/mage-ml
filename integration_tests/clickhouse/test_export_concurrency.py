"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE, and every export but the first failed with "Table ... already exists"
(L-222, as for MySQL).
"""
import re
import threading

import pandas as pd

from mage_ai.io.clickhouse import ClickHouse

EXPORTS = 8


def exports_at_once(ch, clickhouse_settings, clickhouse_database, if_exists, table):
    """EXPORTS exports into table at once, with if_exists; their errors."""
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = ClickHouse(database=clickhouse_database, verbose=False, **clickhouse_settings)
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(30)
            client.export(frame, table_name=table, if_exists=if_exists, index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    return errors


def test_exports_that_create_one_table_at_once_all_write(
    ch, clickhouse_settings, clickhouse_database,
):
    errors = exports_at_once(
        ch, clickhouse_settings, clickhouse_database, 'append', 'made_at_once')
    assert errors == []
    rows = ch.query('SELECT id FROM made_at_once ORDER BY id').result_rows
    assert [row[0] for row in rows] == list(range(EXPORTS))


def test_fail_exports_that_create_one_table_at_once_write_once(
    ch, clickhouse_settings, clickhouse_database,
):
    """With if_exists='fail', one export creates the table and every other one fails:
    a create that skipped an existing table let them all write (I-1110)."""
    errors = exports_at_once(
        ch, clickhouse_settings, clickhouse_database, 'fail', 'made_once')
    assert len(errors) == EXPORTS - 1, errors
    assert all(re.search('already|exist', e, re.IGNORECASE) for e in errors), errors
    rows = ch.query('SELECT id FROM made_once').result_rows
    assert len(rows) == 1, rows
