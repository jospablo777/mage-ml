from unittest.mock import patch

from mage_ai.io.clickhouse import ClickHouse
from mage_ai.tests.base_test import TestCase


class TimeZoneModeTest(TestCase):
    """
    clickhouse-connect's default returned columns zoned in UTC without their zone and columns
    in other zones with theirs, so a UTC column lost its zone on every read.
    """

    def test_columns_come_back_as_the_table_defines_them(self):
        with patch('clickhouse_connect.get_client') as get_client:
            ClickHouse(host='localhost', verbose=False)

        self.assertEqual(get_client.call_args.kwargs['tz_mode'], 'schema')

    def test_a_mode_the_caller_gives_is_kept(self):
        with patch('clickhouse_connect.get_client') as get_client:
            ClickHouse(host='localhost', tz_mode='naive_utc', verbose=False)

        self.assertEqual(get_client.call_args.kwargs['tz_mode'], 'naive_utc')
