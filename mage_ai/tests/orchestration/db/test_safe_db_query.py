"""
safe_db_query tries a query again when the database dropped the connection. With
mysql-connector-python (mage-ml[mysql]) a dropped or refused connection is a DatabaseError,
not an OperationalError, and was raised at once (L-286). Errors waiting cannot fix still are.
"""
import unittest
from unittest.mock import patch

import sqlalchemy

from mage_ai.orchestration import db


def mysql_error(errno, message):
    from mysql.connector import errors

    original = errors.get_mysql_exception(errno, message)
    return sqlalchemy.exc.DBAPIError.instance('SELECT 1', {}, original, errors.Error)


class SafeDbQueryTest(unittest.TestCase):
    def setUp(self):
        rollback = patch.object(db.db_connection, 'session')
        rollback.start()
        self.addCleanup(rollback.stop)

    def query_failing_with(self, *errors):
        calls = []
        outcomes = list(errors)

        @db.safe_db_query
        def query():
            calls.append(1)
            if outcomes:
                raise outcomes.pop(0)
            return 'rows'

        return query, calls

    def test_a_dropped_mysql_connection_is_tried_again(self):
        for errno, message in (
            (2003, "Can't connect to MySQL server on 'db:3306' (111)"),
            (2013, 'Lost connection to MySQL server during query'),
            (1213, 'Deadlock found when trying to get lock'),
        ):
            with self.subTest(errno=errno):
                query, calls = self.query_failing_with(mysql_error(errno, message))
                self.assertEqual(query(), 'rows')
                self.assertEqual(len(calls), 2)

    def test_a_mysql_error_waiting_cannot_fix_is_raised_at_once(self):
        query, calls = self.query_failing_with(
            mysql_error(1054, "Unknown column 'attempt' in 'field list'"),
        )
        with self.assertRaises(sqlalchemy.exc.DatabaseError):
            query()
        self.assertEqual(len(calls), 1)

    def test_other_errors_are_raised_at_once(self):
        query, calls = self.query_failing_with(ValueError('not a database error'))
        with self.assertRaises(ValueError):
            query()
        self.assertEqual(len(calls), 1)
