import unittest
from decimal import Decimal

from mage_integrations.sources.dynamodb import record_value


class RecordValueTests(unittest.TestCase):
    def test_values_as_records_hold_them(self):
        """What the MongoDB tap's row_to_singer_record made of DynamoDB's values, which the
        source used until that tap was removed."""
        item = {'n': Decimal('1.50'), 's': 'x', 'b': b'\x00\xff', 'flag': True, 'nil': None,
                'list': [b'ab', {'deep': b'c'}], 'set': {'a'}}
        self.assertEqual(
            {key: record_value(value) for key, value in item.items()},
            {'n': Decimal('1.50'), 's': 'x', 'b': 'AP8=', 'flag': True, 'nil': None,
             'list': ['YWI=', {'deep': 'Yw=='}], 'set': {'a'}},
        )
