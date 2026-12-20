"""
The server's start with a metadata database it cannot open (Linux campaign, L-171): a
password it refuses stopped nothing, the server said it was running and every request failed
on the database. A refused login now ends the start at once with the reason; a database not
there yet is waited for, then ends it; a migration that fails otherwise is as before.
"""
import unittest
from unittest.mock import patch

from sqlalchemy.exc import OperationalError

from mage_ai.server import server


class DriverError(Exception):
    def __init__(self, text, pgcode=None):
        super().__init__(text)
        self.pgcode = pgcode


def refused(text, pgcode=None):
    return OperationalError('connect', {}, DriverError(text, pgcode))


class MetadataDatabaseAtStartTest(unittest.TestCase):
    def test_a_refused_login_ends_the_start_at_once(self):
        error = refused('connection to server at "db", port 5432 failed: FATAL:  password '
                        'authentication failed for user "mage"', '28P01')
        with patch.object(server.database_manager, 'run_migrations', side_effect=error) as run, \
                patch('time.sleep') as sleep, \
                patch('sys.stderr') as stderr:
            with self.assertRaises(SystemExit) as ended:
                server.migrate_metadata_database()
        self.assertEqual(ended.exception.code, 1)
        self.assertEqual(run.call_count, 1)
        sleep.assert_not_called()
        written = ''.join(c.args[0] for c in stderr.write.call_args_list)
        self.assertIn('password authentication failed', written)
        self.assertIn('MAGE_DATABASE_CONNECTION_URL', written)

    def test_a_database_not_there_yet_is_waited_for(self):
        error = refused('connection to server at "db", port 5432 failed: Connection refused')
        with patch.object(server.database_manager, 'run_migrations',
                          side_effect=[error, error, None]) as run, \
                patch('time.sleep') as sleep:
            server.migrate_metadata_database()
        self.assertEqual(run.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_a_database_that_stays_away_ends_the_start(self):
        error = refused('connection to server at "db", port 5432 failed: Connection refused')
        with patch.object(server.database_manager, 'run_migrations', side_effect=error), \
                patch('time.sleep'), patch('time.monotonic', side_effect=[0, 30, 61, 62]), \
                patch('sys.stderr'), patch.dict('os.environ', {'MAGE_DATABASE_WAIT_SECONDS': '60'}):
            with self.assertRaises(SystemExit) as ended:
                server.migrate_metadata_database()
        self.assertEqual(ended.exception.code, 1)

    def test_another_migration_error_is_printed_as_before(self):
        with patch.object(server.database_manager, 'run_migrations',
                          side_effect=RuntimeError('a migration failed')), \
                patch('traceback.print_exc') as printed:
            server.migrate_metadata_database()
        printed.assert_called_once()


def mysql_error(errno, message):
    """An error as mysql-connector-python (mage-ml[mysql]) raises it and SQLAlchemy wraps it."""
    import sqlalchemy
    from mysql.connector import errors

    original = errors.get_mysql_exception(errno, message)
    return sqlalchemy.exc.DBAPIError.instance('connect', {}, original, errors.Error)


class MySQLMetadataDatabaseAtStartTest(unittest.TestCase):
    """
    L-286: with mage-ml[mysql]'s driver a refused connection is a DatabaseError, not an
    OperationalError. The server printed it, skipped its migrations and started without its
    database, where it waits for PostgreSQL's.
    """

    def test_a_mysql_server_not_there_yet_is_waited_for(self):
        error = mysql_error(2003, "Can't connect to MySQL server on 'db:3306' (111)")
        with patch.object(server.database_manager, 'run_migrations',
                          side_effect=[error, error, None]) as run, \
                patch('time.sleep') as sleep, patch('sys.stderr'):
            server.migrate_metadata_database()
        self.assertEqual(run.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_a_mysql_server_that_stays_away_ends_the_start(self):
        error = mysql_error(2003, "Can't connect to MySQL server on 'db:3306' (111)")
        with patch.object(server.database_manager, 'run_migrations', side_effect=error), \
                patch('time.sleep'), patch('time.monotonic', side_effect=[0, 30, 61, 62]), \
                patch('sys.stderr') as stderr, \
                patch.dict('os.environ', {'MAGE_DATABASE_WAIT_SECONDS': '60'}):
            with self.assertRaises(SystemExit) as ended:
                server.migrate_metadata_database()
        self.assertEqual(ended.exception.code, 1)
        written = ''.join(c.args[0] for c in stderr.write.call_args_list)
        self.assertIn("Can't connect to MySQL server", written)

    def test_a_refused_mysql_login_or_database_ends_the_start_at_once(self):
        for errno, message in (
            (1045, "Access denied for user 'mage'@'10.0.0.5' (using password: YES)"),
            (1049, "Unknown database 'mage'"),
        ):
            with self.subTest(errno=errno), \
                    patch.object(server.database_manager, 'run_migrations',
                                 side_effect=mysql_error(errno, message)) as run, \
                    patch('time.sleep') as sleep, patch('sys.stderr'):
                with self.assertRaises(SystemExit) as ended:
                    server.migrate_metadata_database()
                self.assertEqual(ended.exception.code, 1)
                self.assertEqual(run.call_count, 1)
                sleep.assert_not_called()

    def test_a_migration_that_fails_on_a_reached_mysql_server_is_printed_as_before(self):
        error = mysql_error(1146, "Table 'mage.alembic_version' doesn't exist")
        with patch.object(server.database_manager, 'run_migrations', side_effect=error), \
                patch('time.sleep') as sleep, patch('traceback.print_exc') as printed:
            server.migrate_metadata_database()
        printed.assert_called_once()
        sleep.assert_not_called()

    def test_the_driver_s_own_error_for_a_closed_port_is_waited_for(self):
        """The error as the driver raises it, connecting to a port nothing listens on."""
        import socket

        import sqlalchemy

        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            port = probe.getsockname()[1]
        engine = sqlalchemy.create_engine(
            f'mysql+mysqlconnector://mage:mage@127.0.0.1:{port}/mage',
            connect_args=dict(connection_timeout=5),
        )
        self.addCleanup(engine.dispose)
        attempts = []

        def migrate():
            attempts.append(1)
            if len(attempts) < 2:
                engine.connect().close()

        with patch.object(server.database_manager, 'run_migrations', side_effect=migrate), \
                patch('time.sleep') as sleep, patch('sys.stderr'):
            server.migrate_metadata_database()
        self.assertEqual(len(attempts), 2)
        self.assertEqual(sleep.call_count, 1)
