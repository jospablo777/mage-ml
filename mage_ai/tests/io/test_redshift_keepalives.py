"""
redshift_connector's keepalive timings default to the system's: a load waiting for a cluster
gone without a reset (a failover, a dropped network) waited about 2 h 11 min on Linux, as
MySQL's and PostgreSQL's loads did before they set theirs (Linux campaign, L-077, L-079).
"""
import unittest
from unittest.mock import patch

from mage_ai.io.redshift import Redshift


class RedshiftKeepalivesTest(unittest.TestCase):
    def connect_options(self, **settings):
        with patch('mage_ai.io.redshift.connect') as connect:
            Redshift(host='cluster', user='u', password='p', database='d', verbose=False,
                     **settings).open()
        return connect.call_args.kwargs

    def test_the_connection_probes_after_the_idle_time(self):
        options = self.connect_options()

        self.assertIs(options['tcp_keepalive'], True)
        self.assertEqual(options['tcp_keepalive_idle'], 300)

    def test_settings_win(self):
        options = self.connect_options(
            tcp_keepalive_idle=60, tcp_keepalive_interval=5, tcp_keepalive_count=3, timeout=30,
        )

        self.assertEqual(options['tcp_keepalive_idle'], 60)
        self.assertEqual(options['tcp_keepalive_interval'], 5)
        self.assertEqual(options['tcp_keepalive_count'], 3)
        self.assertEqual(options['timeout'], 30)
