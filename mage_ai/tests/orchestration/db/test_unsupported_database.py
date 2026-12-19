"""
L-236: MySQL cannot hold MageML's metadata (its migrations stop at 42a14d6143f1 with error
1170), and the server, each command and `mage db copy` ended in a traceback from the middle
of the migrations. MariaDB, reached through the same mysql URLs, completes them, so the
server decides: each new connection of a mysql engine asks its version, and MySQL is
refused there. The refusal on a real MySQL server: integration_tests/mysql/
test_metadata_database.py.
"""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.orchestration import db


class Cursor:
    def __init__(self, version):
        self.version = version
        self.closed = False

    def execute(self, statement):
        self.statement = statement

    def fetchone(self):
        return (self.version,)

    def close(self):
        self.closed = True


class Connection:
    def __init__(self, version):
        self.cursors = []
        self.version = version

    def cursor(self):
        self.cursors.append(Cursor(self.version))
        return self.cursors[-1]


def check_of(url_backend, setting='MAGE_DATABASE_CONNECTION_URL'):
    """The connect check refuse_mysql_server adds to an engine of url_backend, or None."""
    engine = SimpleNamespace(url=SimpleNamespace(get_backend_name=lambda: url_backend))
    with patch.object(db.event, 'listen') as listen:
        db.refuse_mysql_server(engine, setting)
    return listen.call_args[0][2] if listen.called else None


class UnsupportedDatabaseTest(unittest.TestCase):
    def test_a_mysql_server_is_refused_and_named(self):
        message = db.mysql_server_message('8.4.7')
        self.assertIn('names a MySQL server (8.4.7)', message)
        self.assertIn('cannot keep its metadata in MySQL', message)
        self.assertIn('Use SQLite (the default), PostgreSQL or MariaDB; SQL Server works '
                      'but is not officially supported.', message)

    def test_a_mariadb_server_behind_a_mysql_url_is_not(self):
        for version in ('11.8.10-MariaDB-ubu2404', '10.6.21-MariaDB', '10.11.11-mariadb-log'):
            with self.subTest(version=version):
                self.assertIsNone(db.mysql_server_message(version))

    def test_each_connection_of_a_mysql_engine_asks_its_server(self):
        check = check_of('mysql')
        refused = Connection('8.0.42')
        with self.assertRaisesRegex(db.UnsupportedMetadataDatabase, r'MySQL server \(8\.0\.42\)'):
            check(refused, None)
        self.assertEqual(refused.cursors[0].statement, 'SELECT VERSION()')
        self.assertTrue(refused.cursors[0].closed)
        check(Connection('11.8.10-MariaDB'), None)

    def test_the_option_is_named_in_the_message(self):
        with self.assertRaisesRegex(db.UnsupportedMetadataDatabase, '^--to names a MySQL'):
            check_of('mysql', '--to')(Connection('8.4.7'), None)

    def test_other_databases_are_not_asked(self):
        for backend in ('sqlite', 'postgresql', 'mssql', 'mariadb'):
            with self.subTest(backend=backend):
                self.assertIsNone(check_of(backend))
