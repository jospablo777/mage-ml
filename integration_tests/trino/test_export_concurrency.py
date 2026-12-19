"""
Exports that create the same table at once. Each checked that the table was not there and
ran CREATE TABLE, and every export but the first failed because the table already existed
(L-222, as for MySQL, ClickHouse, SQL Server and Db2).
"""
import re
import threading

import pandas as pd

EXPORTS = 8


def exports_at_once(trino_settings, trino_catalog, trino_schema, if_exists, table):
    """EXPORTS exports into table at once, with if_exists; their errors."""
    from mage_ai.io.trino import Trino

    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = Trino(catalog=trino_catalog, schema=trino_schema, verbose=False,
                       **trino_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(60)
            client.export(frame, trino_schema, table, if_exists=if_exists, index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')
        finally:
            client.close()

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(240)

    return errors


def test_exports_that_create_one_table_at_once_all_write(
    trino_settings, trino_catalog, trino_schema,
):
    import trino

    errors = exports_at_once(
        trino_settings, trino_catalog, trino_schema, 'append', 'made_at_once')
    assert errors == []

    cursor = trino.dbapi.connect(**trino_settings).cursor()
    cursor.execute(f'SELECT id FROM {trino_catalog}.{trino_schema}.made_at_once ORDER BY id')
    assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))


def test_fail_exports_that_create_one_table_at_once_write_once(
    trino_settings, trino_catalog, trino_schema,
):
    """With if_exists='fail', one export creates the table and every other one fails:
    a create that skipped an existing table let them all write (I-1110)."""
    errors = exports_at_once(
        trino_settings, trino_catalog, trino_schema, 'fail', 'made_once')
    assert len(errors) == EXPORTS - 1, errors
    assert all(re.search('already|exist', e, re.IGNORECASE) for e in errors), errors
    import trino

    cursor = trino.dbapi.connect(**trino_settings).cursor()
    cursor.execute(f'SELECT id FROM {trino_catalog}.{trino_schema}.made_once')
    rows = cursor.fetchall()
    assert len(rows) == 1, rows
