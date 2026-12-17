"""
Exports that append to one Iceberg table at once, through Trino. Iceberg commits
optimistically: an append that lost to another failed with ICEBERG_COMMIT_ERROR "Failed to
update table due to concurrent updates", and its run failed (L-223). Such a commit wrote
nothing, so the append is made again.
"""
import threading

import pandas as pd
import pytest

EXPORTS = 8


@pytest.mark.parametrize('trino_catalog', ['iceberg'], indirect=True)
def test_appends_to_one_iceberg_table_at_once_all_land(
    trino_settings, trino_catalog, trino_schema,
):
    import trino

    from mage_ai.io.trino import Trino

    cursor = trino.dbapi.connect(**trino_settings).cursor()
    cursor.execute(f'CREATE TABLE {trino_catalog}.{trino_schema}.appended (id BIGINT, who VARCHAR)')
    cursor.fetchall()
    barrier = threading.Barrier(EXPORTS)
    errors = []

    def export(number):
        client = Trino(catalog=trino_catalog, schema=trino_schema, verbose=False,
                       **trino_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': [number], 'who': [f'export {number}']})
            barrier.wait(60)
            client.export(frame, trino_schema, 'appended', if_exists='append', index=False)
        except Exception as error:
            errors.append(f'{number}: {type(error).__name__}: {str(error)[:200]}')
        finally:
            client.close()

    threads = [threading.Thread(target=export, args=(n,)) for n in range(EXPORTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(240)

    assert errors == []
    cursor.execute(f'SELECT id FROM {trino_catalog}.{trino_schema}.appended ORDER BY id')
    assert [row[0] for row in cursor.fetchall()] == list(range(EXPORTS))
