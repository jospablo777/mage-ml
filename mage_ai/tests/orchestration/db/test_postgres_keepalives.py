"""
MageML's metadata database on PostgreSQL notices a server that stopped answering within
about a minute. Its connections had no keepalives of their own: with the database's
container taken off its network while a query waited, the session was still waiting 600 s
later, and libpq's defaults wait about 2 h 11 min on Linux, the scheduler and the server's
requests with it (Linux campaign).
"""
import unittest

from mage_ai.orchestration.db import connect_args_for


class PostgresKeepalivesTest(unittest.TestCase):
    def test_a_postgres_url_gets_keepalives_of_about_a_minute(self):
        found = connect_args_for('postgresql+psycopg2://mage:secret@db:5432/mage')
        self.assertEqual(found['keepalives'], 1)
        self.assertLessEqual(
            found['keepalives_idle']
            + found['keepalives_interval'] * found['keepalives_count'], 90)
        self.assertEqual(found['options'], '-c timezone=utc')
        self.assertEqual(connect_args_for('postgresql://mage@db/mage')['keepalives'], 1)
        self.assertEqual(connect_args_for('postgresql+psycopg://mage@db/mage')['keepalives'], 1)

    def test_values_in_the_url_win(self):
        found = connect_args_for(
            'postgresql+psycopg2://mage@db/mage?keepalives_idle=600&keepalives=0')
        self.assertNotIn('keepalives_idle', found)
        self.assertNotIn('keepalives', found)
        self.assertIn('keepalives_count', found)

    def test_other_drivers_and_sqlite_get_none(self):
        self.assertNotIn('keepalives', connect_args_for('postgresql+pg8000://mage@db/mage'))
        self.assertEqual(connect_args_for('sqlite:///mage-ai.db'),
                         dict(check_same_thread=False))
