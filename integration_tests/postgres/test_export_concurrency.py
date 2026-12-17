"""
Two exports that create the same table at once. Both saw no table and both ran CREATE TABLE;
the second failed with "duplicate key value violates unique constraint
pg_type_typname_nsp_index" when the first committed, and its run failed (L-217).
"""
import threading
import time

import pandas as pd

from integration_tests.conftest import LOCK_TIMEOUT
from mage_ai.io import postgres as postgres_module
from mage_ai.io.postgres import Postgres


def test_two_exports_that_create_one_table_both_write(pg, schema, postgres_settings):
    first_created = threading.Event()
    release_first = threading.Event()
    real_enabled = postgres_module.postgres_native.enabled
    errors = {}

    def enabled():
        # Called after the table is created, before the commit: the first export holds
        # its transaction open here until the second is waiting.
        if threading.current_thread().name == 'first':
            first_created.set()
            release_first.wait(30)
        return real_enabled()

    def export(name, start):
        client = Postgres(verbose=False, options=LOCK_TIMEOUT, **postgres_settings)
        client.open()
        try:
            frame = pd.DataFrame({'id': range(start, start + 3), 'who': name})
            client.export(frame, schema, 'made_at_once', index=False, if_exists='append')
        except Exception as error:
            errors[name] = error
        finally:
            client.close()

    postgres_module.postgres_native.enabled = enabled
    try:
        first = threading.Thread(target=export, args=('first', 0), name='first')
        second = threading.Thread(target=export, args=('second', 10), name='second')
        first.start()
        assert first_created.wait(30)
        second.start()
        # The second export waits for a lock the first holds.
        with pg.cursor() as cursor:
            for _ in range(300):
                cursor.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                    'AND datname = current_database()'
                )
                waiting = cursor.fetchone()[0]
                # A new snapshot of pg_stat_activity each time.
                pg.rollback()
                if waiting:
                    break
                time.sleep(0.05)
        release_first.set()
        first.join(60)
        second.join(60)
    finally:
        release_first.set()
        postgres_module.postgres_native.enabled = real_enabled

    assert errors == {}
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT who, count(*) FROM {schema}.made_at_once GROUP BY who ORDER BY who')
        assert cursor.fetchall() == [('first', 3), ('second', 3)]
    pg.rollback()
