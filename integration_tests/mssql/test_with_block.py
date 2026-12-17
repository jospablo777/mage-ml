"""
A with block's execute() is saved when the block ends without an error (I-1080b): pymssql
opens a transaction for the statement and closing the client rolled it back.
"""
import uuid

import pytest


@pytest.fixture
def table(mssql_settings):
    from mage_ai.io.mssql import MSSQL

    name = f'with_block_{uuid.uuid4().hex[:8]}'
    with MSSQL(**mssql_settings, verbose=False) as setup:
        setup.execute(f'CREATE TABLE {name} (id INT)')
        setup.execute(f'INSERT INTO {name} VALUES (1), (2)')
        setup.conn.commit()
    yield name
    with MSSQL(**mssql_settings, verbose=False) as cleanup:
        cleanup.execute(f'DROP TABLE {name}')
        cleanup.conn.commit()


def count(mssql_settings, table):
    from mage_ai.io.mssql import MSSQL

    with MSSQL(**mssql_settings, verbose=False) as reader:
        return int(reader.load(f'SELECT COUNT(*) AS n FROM {table}')['n'].iloc[0])


def test_a_with_block_saves_what_execute_ran(mssql_settings, table):
    from mage_ai.io.mssql import MSSQL

    with MSSQL(**mssql_settings, verbose=False) as loader:
        loader.execute(f'DELETE FROM {table} WHERE id = 1')

    assert count(mssql_settings, table) == 1, 'the DELETE must be saved'


def test_a_with_block_that_fails_saves_nothing(mssql_settings, table):
    from mage_ai.io.mssql import MSSQL

    with pytest.raises(ValueError):
        with MSSQL(**mssql_settings, verbose=False) as loader:
            loader.execute(f'DELETE FROM {table}')
            raise ValueError('the block failed')

    assert count(mssql_settings, table) == 2, 'the DELETE must be rolled back'
