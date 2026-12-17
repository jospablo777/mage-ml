"""
I-1080b: `with MySQL.with_config(...) as loader: loader.execute('DELETE ...')` changed
nothing: the driver opened a transaction for the statement and closing the client rolled
it back. Clients whose drivers start with autocommit off commit when the with block ends
without an error, as Postgres does.
"""
import unittest

from mage_ai.io.clickhouse import ClickHouse
from mage_ai.io.db2 import Db2
from mage_ai.io.duckdb import DuckDB
from mage_ai.io.mssql import MSSQL
from mage_ai.io.mysql import MySQL
from mage_ai.io.oracledb import OracleDB
from mage_ai.io.redshift import Redshift
from mage_ai.io.snowflake import Snowflake
from mage_ai.io.trino import Trino

COMMITTING = (Db2, MSSQL, MySQL, OracleDB, Redshift)


class Connection:
    def __init__(self, fail_commit=False):
        self.calls = []
        self.fail_commit = fail_commit

    def commit(self):
        self.calls.append('commit')
        if self.fail_commit:
            raise RuntimeError('the commit failed')

    def close(self):
        self.calls.append('close')


def client(cls, connection):
    """A client that holds an open connection; __exit__ is what a with block runs last."""
    loader = cls.__new__(cls)
    loader.verbose = False
    loader._ctx = connection
    return loader


class CommitOnExitTest(unittest.TestCase):
    def test_a_with_block_without_an_error_commits_then_closes(self):
        for cls in COMMITTING:
            with self.subTest(cls=cls.__name__):
                connection = Connection()
                client(cls, connection).__exit__(None, None, None)
                self.assertEqual(connection.calls, ['commit', 'close'])

    def test_an_error_closes_without_a_commit(self):
        for cls in COMMITTING:
            with self.subTest(cls=cls.__name__):
                connection = Connection()
                error = ValueError('the block failed')
                client(cls, connection).__exit__(ValueError, error, None)
                self.assertEqual(connection.calls, ['close'])

    def test_a_failed_commit_still_closes_and_says_so(self):
        connection = Connection(fail_commit=True)
        with self.assertRaisesRegex(RuntimeError, 'the commit failed'):
            client(MySQL, connection).__exit__(None, None, None)
        self.assertEqual(connection.calls, ['commit', 'close'])

    def test_clients_that_autocommit_or_have_no_transactions_only_close(self):
        # DuckDB and Snowflake autocommit (DuckDB raises on a commit with nothing open),
        # Trino's client autocommits, ClickHouse has no transactions.
        for cls in (DuckDB, Snowflake, Trino, ClickHouse):
            with self.subTest(cls=cls.__name__):
                self.assertFalse(getattr(cls, 'commit_on_exit', False))
