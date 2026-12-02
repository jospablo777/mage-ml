import datetime as dt
import decimal

from mysql.connector.constants import FieldFlag, FieldType

from mage_ai.io import mysql_types
from mage_ai.tests.base_test import TestCase


class FakeCursor:
    def __init__(self, description, rows):
        self.description = description
        self._rows = rows

    def fetchall(self):
        return self._rows


def column(name, type_code, flags=0):
    return (name, type_code, None, None, None, None, True, flags)


class FrameWithNullableIntegersTest(TestCase):
    def test_integers_stay_integers_and_other_columns_match_read_sql(self):
        cursor = FakeCursor(
            [
                column('big', FieldType.LONGLONG),
                column('ubig', FieldType.LONGLONG, FieldFlag.UNSIGNED),
                column('flag', FieldType.TINY),
                column('amount', FieldType.NEWDECIMAL),
                column('name', FieldType.VAR_STRING),
                column('at', FieldType.DATETIME),
                column('bits', FieldType.BIT, FieldFlag.UNSIGNED),
            ],
            [
                (2**63 - 1, 2**64 - 1, 1, decimal.Decimal('1.25'), 'a',
                 dt.datetime(2024, 1, 1, 12), 5),
                (None, None, None, None, None, None, None),
            ],
        )

        frame = mysql_types.frame_with_nullable_integers(cursor)

        # read_sql made these float64, rounding 2**63 - 1 to 9.223372036854776e18.
        self.assertEqual(frame['big'].tolist()[0], 2**63 - 1)
        self.assertEqual(str(frame['big'].dtype), 'Int64')
        self.assertEqual(frame['ubig'].tolist()[0], 2**64 - 1)
        self.assertEqual(str(frame['ubig'].dtype), 'UInt64')
        self.assertEqual(str(frame['flag'].dtype), 'Int64')
        self.assertEqual(str(frame['bits'].dtype), 'UInt64')
        # As read_sql builds them: DECIMAL as float, text as str, DATETIME as datetime64.
        self.assertEqual(str(frame['amount'].dtype), 'float64')
        self.assertEqual(str(frame['name'].dtype), 'str')
        self.assertEqual(str(frame['at'].dtype), 'datetime64[us]')

    def test_duplicate_column_names(self):
        cursor = FakeCursor(
            [column('a', FieldType.LONG), column('a', FieldType.VAR_STRING)],
            [(1, 'x'), (None, 'y')],
        )

        frame = mysql_types.frame_with_nullable_integers(cursor)

        self.assertEqual(frame.columns.tolist(), ['a', 'a'])
        self.assertEqual(frame.iloc[:, 0].tolist()[0], 1)
        self.assertEqual(frame.iloc[:, 1].tolist(), ['x', 'y'])


def described(name, type_code, flags=0, charset=None):
    return (name, type_code, None, None, None, None, True, flags, charset)


class ArrowTableTest(TestCase):
    """Arrow columns typed by MySQL's types, as MySQL.load with exact_types reads them."""

    def test_each_mysql_type_has_its_arrow_type_and_values(self):
        rows = [(
            -(2**63), 2**64 - 1, 2026, 5, 1.5, decimal.Decimal('12.340'),
            dt.date(2026, 12, 1), dt.datetime(2026, 12, 1, 8, 30),
            dt.datetime(2026, 12, 1, 8, 30, tzinfo=dt.timezone.utc), dt.timedelta(hours=1),
            '{"a": 1}', b'\x00\x01', {'b', 'a'}, 'small', b'caf\xc3\xa9', None,
        )]
        cursor = FakeCursor([
            described('big', FieldType.LONGLONG),
            described('ubig', FieldType.LONGLONG, FieldFlag.UNSIGNED),
            described('year', FieldType.YEAR),
            described('bits', FieldType.BIT),
            described('ratio', FieldType.DOUBLE),
            described('amount', FieldType.NEWDECIMAL),
            described('day', FieldType.DATE),
            described('at', FieldType.DATETIME),
            described('stamp', FieldType.TIMESTAMP),
            described('took', FieldType.TIME),
            described('doc', FieldType.JSON),
            described('raw', FieldType.BLOB, charset=mysql_types.BINARY_CHARSET),
            described('tags', FieldType.STRING),
            described('size', FieldType.ENUM),
            described('name', FieldType.VAR_STRING),
            described('nothing', FieldType.NULL),
        ], rows)

        table = mysql_types.arrow_table_from_cursor(cursor)

        types = {field.name: str(field.type) for field in table.schema}
        self.assertEqual(types, {
            'big': 'int64', 'ubig': 'uint64', 'year': 'int16', 'bits': 'uint64',
            'ratio': 'double', 'amount': 'decimal128(5, 3)', 'day': 'date32[day]',
            'at': 'timestamp[us]', 'stamp': 'timestamp[us, tz=UTC]', 'took': 'duration[us]',
            'doc': 'string', 'raw': 'binary', 'tags': 'list<item: string>',
            'size': 'string', 'name': 'string', 'nothing': 'null',
        })
        row = table.to_pylist()[0]
        self.assertEqual(row['ubig'], 2**64 - 1)
        self.assertEqual(row['amount'], decimal.Decimal('12.340'))
        # SET values come as sets in any order; the list is sorted.
        self.assertEqual(row['tags'], ['a', 'b'])
        self.assertEqual(row['name'], 'café')

    def test_decimals_take_the_narrowest_type_that_holds_every_value(self):
        values = [decimal.Decimal('1.5'), decimal.Decimal('-123.25'), None, decimal.Decimal('NaN')]
        self.assertEqual(str(mysql_types._decimal_type(values)), 'decimal128(5, 2)')
        wide = [decimal.Decimal('1' * 45)]
        self.assertEqual(str(mysql_types._decimal_type(wide)), 'decimal256(45, 0)')
        cursor = FakeCursor([described('amount', FieldType.NEWDECIMAL)],
                            [(decimal.Decimal('NaN'),), (decimal.Decimal('2.5'),)])
        # A value Arrow decimals cannot hold is null, not an error.
        self.assertEqual(mysql_types.arrow_table_from_cursor(cursor).column('amount').to_pylist(),
                         [None, decimal.Decimal('2.5')])

    def test_an_empty_result_keeps_its_columns(self):
        table = mysql_types.arrow_table_from_cursor(FakeCursor([
            described('id', FieldType.LONG), described('name', FieldType.VARCHAR),
        ], []))
        self.assertEqual(table.num_rows, 0)
        self.assertEqual(table.column_names, ['id', 'name'])

    def test_repeated_column_names_ask_for_aliases(self):
        cursor = FakeCursor([described('id', FieldType.LONG), described('id', FieldType.LONG)],
                            [(1, 2)])
        with self.assertRaisesRegex(ValueError, 'more than once'):
            mysql_types.arrow_table_from_cursor(cursor)

    def test_the_decimal_column_that_holds_the_values(self):
        self.assertEqual(
            mysql_types.decimal_column_type([decimal.Decimal('12.340'), None]), 'DECIMAL(5, 3)')
        self.assertEqual(mysql_types.decimal_column_type([None]), 'DECIMAL(1, 0)')
        # Beyond MySQL's DECIMAL(65, 30): no column holds it.
        self.assertIsNone(mysql_types.decimal_column_type([decimal.Decimal('1' * 66)]))
        self.assertIsNone(mysql_types.decimal_column_type([decimal.Decimal('0.' + '1' * 31)]))
