"""
A load through the Rust client keeps the PostgreSQL client's keepalives. postgres_native
took `keepalives` and `keepalives_idle` as settings it reproduces, then left them out of
the profile, and the Rust client used its crate's 2 hours: a load from a server gone without
a reset waited about 2 h 11 min (Linux campaign).
"""
import unittest

from mage_ai.io.postgres_native import connection_settings


class NativeKeepalivesTest(unittest.TestCase):
    def test_keepalives_reach_the_rust_client(self):
        profile = connection_settings(
            dict(dbname='shop', user='u', password='p', keepalives=1, keepalives_idle=45),
            'db', 5432)
        self.assertEqual(profile['POSTGRES_KEEPALIVES'], '1')
        self.assertEqual(profile['POSTGRES_KEEPALIVES_IDLE'], '45')

    def test_without_them_the_rust_client_s_default_applies(self):
        profile = connection_settings(dict(dbname='shop', user='u', password='p'), 'db', 5432)
        self.assertNotIn('POSTGRES_KEEPALIVES', profile)
        self.assertNotIn('POSTGRES_KEEPALIVES_IDLE', profile)
