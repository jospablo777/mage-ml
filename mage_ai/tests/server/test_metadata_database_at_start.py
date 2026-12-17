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
