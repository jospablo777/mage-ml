"""
A with block's execute() is saved when the block ends without an error (I-1080b): the
driver opened a transaction for the statement and closing the client rolled it back.
"""
import pytest


@pytest.fixture
def table(my):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE with_block (id INT)')
        cursor.execute('INSERT INTO with_block VALUES (1), (2)')
    return 'with_block'


def count(my, table):
    with my.cursor() as cursor:
        cursor.execute(f'SELECT COUNT(*) FROM {table}')
        return cursor.fetchone()[0]


def client(mysql_settings, mysql_database):
    from mage_ai.io.mysql import MySQL

    return MySQL(database=mysql_database, verbose=False, **mysql_settings)


def test_a_with_block_saves_what_execute_ran(my, table, mysql_settings, mysql_database):
    with client(mysql_settings, mysql_database) as loader:
        loader.execute(f'DELETE FROM {table} WHERE id = 1')

    assert count(my, table) == 1, 'the DELETE must be saved'


def test_a_with_block_that_fails_saves_nothing(my, table, mysql_settings, mysql_database):
    with pytest.raises(ValueError):
        with client(mysql_settings, mysql_database) as loader:
            loader.execute(f'DELETE FROM {table}')
            raise ValueError('the block failed')

    assert count(my, table) == 2, 'the DELETE must be rolled back'
