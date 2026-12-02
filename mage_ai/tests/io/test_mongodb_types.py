import datetime as dt
import decimal
import uuid

import numpy as np
import pandas as pd
import pyarrow as pa
from bson import Binary, Decimal128, ObjectId
from bson.int64 import Int64
from bson.regex import Regex
from bson.timestamp import Timestamp as BsonTimestamp

from mage_ai.io import mongodb_types
from mage_ai.tests.base_test import TestCase


class ToBsonTest(TestCase):
    """Values pymongo refused (InvalidDocument, ValueError) become ones BSON stores."""

    def test_values_without_a_bson_type_become_ones_with_one(self):
        to_bson = mongodb_types.to_bson
        for missing in (None, pd.NA, pd.NaT, float('nan')):
            with self.subTest(missing=missing):
                self.assertIsNone(to_bson(missing))
        self.assertEqual(to_bson(decimal.Decimal('1.10')), Decimal128('1.10'))
        self.assertEqual(to_bson(dt.date(2026, 12, 1)),
                         dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
        self.assertEqual(to_bson(dt.timedelta(minutes=2)), 120.0)
        self.assertEqual(to_bson(pd.Timedelta(seconds=3)), 3.0)
        self.assertEqual(to_bson(dt.time(8, 30)), '08:30:00')
        self.assertEqual(to_bson(pd.Timestamp('2026-12-01 08:30')), dt.datetime(2026, 12, 1, 8, 30))
        self.assertEqual(to_bson(np.int64(7)), 7)
        self.assertIsInstance(to_bson(np.int64(7)), int)
        self.assertEqual(to_bson(np.array([1, 2])), [1, 2])
        # Sets have no order: sorted, so the same set writes the same array.
        self.assertEqual(to_bson({'b', 'a'}), ['a', 'b'])
        self.assertEqual(to_bson({1: [decimal.Decimal('2')]}), {'1': [Decimal128('2')]})
        same = dt.datetime(2026, 1, 1)
        self.assertIs(to_bson(same), same)

    def test_records_of_a_frame_are_bson_ready_documents(self):
        frame = pd.DataFrame({
            'id': pd.array([1, None], dtype='Int64'),
            'amount': [decimal.Decimal('1.5'), None],
            'tags': pd.Series([['a'], None], dtype=pd.ArrowDtype(pa.list_(pa.string()))),
        })
        self.assertEqual(mongodb_types.records_for_export(frame), [
            {'id': 1, 'amount': Decimal128('1.5'), 'tags': ['a']},
            {'id': None, 'amount': None, 'tags': None},
        ])


class FromBsonTest(TestCase):
    def test_bson_values_become_python_values(self):
        object_id = ObjectId()
        key = uuid.uuid4()
        value = mongodb_types.from_bson({
            'id': object_id,
            'amount': Decimal128('1.25'),
            'count': Int64(3),
            'at': dt.datetime(2026, 12, 1, 8, 30),
            'key': key,
            'raw': Binary(b'\x01'),
            'pattern': Regex('^a'),
            'list': [Int64(1)],
        })
        self.assertEqual(value['id'], str(object_id))
        self.assertEqual(value['amount'], decimal.Decimal('1.25'))
        self.assertIs(type(value['count']), int)
        # pymongo's naive datetimes are UTC.
        self.assertEqual(value['at'].tzinfo, dt.timezone.utc)
        self.assertEqual(value['key'], str(key))
        self.assertEqual(value['raw'], b'\x01')
        self.assertIsInstance(value['pattern'], str)
        self.assertEqual(value['list'], [1])
        self.assertIsInstance(mongodb_types.from_bson(BsonTimestamp(1, 1)), str)

    def test_documents_become_columns_and_mixed_fields_json_text(self):
        table = mongodb_types.arrow_table_from_documents([
            {'id': 1, 'amount': Decimal128('1.5'), 'mixed': 'a', 'when': dt.datetime(2026, 1, 1)},
            {'id': None, 'mixed': {'nested': decimal.Decimal('2')}, 'extra': True},
        ])
        self.assertEqual(table.column_names, ['id', 'amount', 'mixed', 'when', 'extra'])
        self.assertEqual(str(table.schema.field('id').type), 'int64')
        self.assertTrue(pa.types.is_decimal(table.schema.field('amount').type))
        self.assertEqual(table.column('amount').to_pylist()[1], None)
        # A string and a document in one field: JSON text, the Decimal as its digits.
        self.assertEqual(table.column('mixed').to_pylist(), ['"a"', '{"nested": "2"}'])
        self.assertEqual(table.column('extra').to_pylist(), [None, True])
        self.assertEqual(mongodb_types.arrow_table_from_documents([]).num_columns, 0)

    def test_json_text_of_values_json_has_no_type_for(self):
        default = mongodb_types._json_default
        self.assertEqual(default(dt.date(2026, 1, 1)), '2026-01-01')
        self.assertEqual(default(b'\x0f'), '0f')
        self.assertEqual(default(decimal.Decimal('1.0')), '1.0')
        self.assertEqual(default(object), str(object))
