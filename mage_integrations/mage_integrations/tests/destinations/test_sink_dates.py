import datetime
import unittest

from mage_integrations.destinations.sink import parse_datelike


class ParseDatelikeTests(unittest.TestCase):
    def test_a_time_stays_as_it_is(self):
        self.assertEqual(parse_datelike('10:30:00', 'time'), '10:30:00')

    def test_missing_parts_do_not_depend_on_the_day(self):
        self.assertEqual(parse_datelike('2024-05', 'date'), datetime.datetime(2024, 5, 1))
        self.assertEqual(parse_datelike('10:30', 'date-time'),
                         datetime.datetime(1970, 1, 1, 10, 30))

    def test_full_values_are_unchanged(self):
        self.assertEqual(
            parse_datelike('2024-02-29T12:00:00.5+02:00', 'date-time'),
            datetime.datetime(2024, 2, 29, 12, 0, 0, 500000,
                              tzinfo=datetime.timezone(datetime.timedelta(hours=2))))
