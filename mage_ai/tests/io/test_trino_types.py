import datetime as dt
import decimal
import uuid

import numpy as np
import pandas as pd
import pyarrow as pa

from mage_ai.io import trino_types
from mage_ai.tests.base_test import TestCase


class ColumnTypeTest(TestCase):
    def test_types_hold_the_values(self):
        cases = [
            (pd.Series([1], dtype='int8'), 'TINYINT'),
            (pd.Series([1], dtype='uint8'), 'SMALLINT'),
            (pd.Series([1], dtype='uint32'), 'BIGINT'),
            (pd.Series([2**64 - 1], dtype='uint64'), 'DECIMAL(20, 0)'),
            (pd.array([1, None], dtype='Int64'), 'BIGINT'),
            (pd.Series([1.5], dtype='float32'), 'REAL'),
            (pd.Series([True, None], dtype='boolean'), 'BOOLEAN'),
            (pd.Series(['a'], dtype='str'), 'VARCHAR'),
            (pd.Series(pd.to_datetime(['2024-01-01'])), 'TIMESTAMP(6)'),
            (pd.Series(pd.to_datetime(['2024-01-01']).tz_localize('UTC')),
             'TIMESTAMP(6) WITH TIME ZONE'),
            (pd.Series(pd.to_timedelta(['1s'])), 'BIGINT'),
            (pd.Series([dt.date(2024, 1, 1), None]), 'DATE'),
            (pd.Series([decimal.Decimal('1.25'), None]), 'DECIMAL(3, 2)'),
            (pd.Series([decimal.Decimal('NaN')]), 'VARCHAR'),
            (pd.Series([2**100], dtype=object), 'DECIMAL(31, 0)'),
            (pd.Series([2**200], dtype=object), 'VARCHAR'),
            (pd.Series([uuid.uuid4()]), 'UUID'),
            (pd.Series([b'x']), 'VARBINARY'),
            (pd.Series([dt.time(1)]), 'TIME(6)'),
            (pd.Series([{'a': 1}]), 'VARCHAR'),
            (pd.Series([None, None], dtype=object), 'VARCHAR'),
            (pd.Series(pd.Categorical(['a'])), 'VARCHAR'),
            (pd.Series([1, None], dtype=pd.ArrowDtype(pa.int16())), 'SMALLINT'),
            (pd.Series([dt.date(2024, 1, 1)], dtype=pd.ArrowDtype(pa.date32())), 'DATE'),
        ]
        for series, expected in cases:
            self.assertEqual(trino_types.column_type(pd.Series(series)), expected, series)

    def test_delta_lake_types(self):
        """The Delta Lake connector has no UUID or TIME type and stores zoned timestamps
        in milliseconds."""
        zoned = pd.Series(pd.to_datetime(['2024-01-01']).tz_localize('UTC'))
        self.assertEqual(
            trino_types.column_type(zoned, connector='delta_lake'),
            'TIMESTAMP(3) WITH TIME ZONE',
        )
        self.assertEqual(
            trino_types.column_type(pd.Series([uuid.uuid4()]), connector='delta_lake'),
            'VARCHAR',
        )
        self.assertEqual(
            trino_types.column_type(pd.Series([dt.time(1)]), connector='delta_lake'),
            'VARCHAR',
        )

    def test_timestamp_precision(self):
        series = pd.Series(pd.to_datetime(['2024-01-01']))
        self.assertEqual(
            trino_types.column_type(series, timestamp_precision=3), 'TIMESTAMP(3)',
        )


class LiteralTest(TestCase):
    def test_literals(self):
        zone = dt.timezone(dt.timedelta(hours=5, minutes=30))
        cases = [
            (None, 'BIGINT', 'NULL'),
            (np.nan, 'DOUBLE', 'NULL'),
            (pd.NA, 'VARCHAR', 'NULL'),
            (pd.NaT, 'TIMESTAMP(6)', 'NULL'),
            (np.datetime64('NaT', 'ns'), 'TIMESTAMP(6)', 'NULL'),
            (True, 'BOOLEAN', 'TRUE'),
            (np.int64(-5), 'BIGINT', '-5'),
            (pd.Timedelta('1.5s'), 'BIGINT', '1500000'),
            (float('inf'), 'DOUBLE', "DOUBLE 'Infinity'"),
            (np.float32(1.5), 'REAL', "REAL '1.5'"),
            (2**64 - 1, 'DECIMAL(20, 0)', "DECIMAL '18446744073709551615'"),
            (decimal.Decimal('1E+2'), 'DECIMAL(3,0)', "DECIMAL '100'"),
            ("it's", 'VARCHAR', "'it''s'"),
            ({'a': [1, None]}, 'VARCHAR', '\'{"a": [1, null]}\''),
            (['x'], 'array(varchar)', 'CAST(JSON \'["x"]\' AS array(varchar))'),
            (b'\x00\xff', 'VARBINARY', "X'00ff'"),
            (dt.date(1, 2, 3), 'DATE', "DATE '0001-02-03'"),
            (pd.Timestamp('2024-01-02 03:04:05.123456789'), 'TIMESTAMP(6)',
             "TIMESTAMP '2024-01-02 03:04:05.123456789'"),
            (dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=zone), 'TIMESTAMP(6) WITH TIME ZONE',
             "TIMESTAMP '2024-01-02 03:04:05.000000 +05:30'"),
            # A naive column holds the instant in UTC.
            (dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=zone), 'TIMESTAMP(6)',
             "TIMESTAMP '2024-01-01 21:34:05.000000'"),
            (dt.datetime(2024, 1, 2), 'timestamp(6) with time zone',
             "TIMESTAMP '2024-01-02 00:00:00.000000 UTC'"),
            (dt.time(1, 2, 3), 'TIME(6)', "TIME '01:02:03'"),
            (uuid.UUID(int=1), 'UUID', "UUID '00000000-0000-0000-0000-000000000001'"),
            ('2024-01-01', 'DATE', "CAST('2024-01-01' AS DATE)"),
            ('{"a": 1}', 'json', 'JSON \'{"a": 1}\''),
        ]
        for value, trino_type, expected in cases:
            self.assertEqual(trino_types.literal(value, trino_type), expected, value)


class InsertStatementsTest(TestCase):
    def test_rows_are_split_by_length(self):
        rows = [(i, f'text {i}') for i in range(100)]

        statements = list(trino_types.insert_statements(
            '"c"."s"."t"', ['id', 'text'], ['BIGINT', 'VARCHAR'], iter(rows), 500,
        ))

        self.assertTrue(all(len(s) <= 500 for s in statements))
        self.assertTrue(statements[0].startswith('INSERT INTO "c"."s"."t" ("id", "text") VALUES'))
        self.assertEqual(sum(s.count("'text ") for s in statements), 100)

    def test_no_rows(self):
        self.assertEqual(list(trino_types.insert_statements('t', ['a'], ['BIGINT'], iter([]),
                                                            100)), [])


class LoadTest(TestCase):
    DESCRIPTION = [('big', 'bigint'), ('amount', 'decimal(10, 2)'),
                   ('at', 'timestamp(6) with time zone'), ('key', 'uuid')]
    ROWS = [
        [2**63 - 1, decimal.Decimal('1.25'),
         dt.datetime(2024, 1, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=-4))),
         uuid.UUID(int=1)],
        [None, None, None, None],
    ]

    def test_nullable_integers(self):
        """read_sql turned integer columns with a NULL into float64."""
        frame = trino_types.frame_with_nullable_integers(self.DESCRIPTION, self.ROWS)

        self.assertEqual(str(frame['big'].dtype), 'Int64')
        self.assertEqual(frame['big'][0], 2**63 - 1)

    def test_nullable_integers_give_zoned_timestamps_in_utc(self):
        # SQL blocks on Trino load this way. Trino keeps each value's zone, so rows in two
        # zones made an object column (.dt failed), while read_sql and the Arrow loads give
        # UTC.
        new_york = dt.timezone(dt.timedelta(hours=-5))
        berlin = dt.timezone(dt.timedelta(hours=1))
        rows = [[dt.datetime(2024, 1, 1, 7, tzinfo=new_york)],
                [dt.datetime(2024, 1, 1, 13, tzinfo=berlin)], [None]]

        frame = trino_types.frame_with_nullable_integers(
            [('at', 'timestamp(3) with time zone')], rows,
        )

        self.assertEqual(str(frame['at'].dtype), 'datetime64[us, UTC]')
        self.assertEqual(frame['at'].dt.hour.tolist()[:2], [12, 12])
        self.assertTrue(pd.isna(frame['at'][2]))

    def test_arrow_table(self):
        table = trino_types.arrow_table(self.DESCRIPTION, self.ROWS)

        self.assertEqual(table.schema.types, [
            pa.int64(), pa.decimal128(10, 2), pa.timestamp('us', tz='UTC'), pa.string(),
        ])
        self.assertEqual(table['at'][0].as_py(), dt.datetime(2024, 1, 1, 16,
                                                             tzinfo=dt.timezone.utc))


class Row(tuple):
    """A row of the trino client: a tuple whose fields have names."""

    def __new__(cls, names, values):
        row = super().__new__(cls, values)
        row._names = names
        return row


class EveryLoadTypeTest(TestCase):
    """Each Trino type of a query result as its Arrow column (Trino.load exact_types)."""

    def test_each_trino_type_has_its_arrow_column(self):
        description = [
            ('flag', 'boolean'), ('small', 'smallint'), ('ratio', 'real'), ('value', 'double'),
            ('name', 'varchar(10)'), ('raw', 'varbinary'), ('day', 'date'),
            ('clock', 'time(6)'), ('at', 'timestamp(6)'), ('took', 'interval day to second'),
            ('tags', 'array(varchar)'), ('attrs', 'map(varchar, integer)'),
            ('point', 'row(x integer, y integer)'), ('doc', 'json'), ('odd', 'ipaddress'),
        ]
        rows = [[
            True, 3, 1.5, 2.25, 'a', b'\x01', dt.date(2026, 1, 2), dt.time(8, 30),
            dt.datetime(2026, 1, 2, 8, 30), dt.timedelta(seconds=90), ['x', None],
            {'k': 1}, Row(('x', 'y'), (1, 2)), '{"a": 1}', '10.0.0.1',
        ], [None] * 15]

        table = trino_types.arrow_table(description, rows)

        types = {field.name: str(field.type) for field in table.schema}
        self.assertEqual(types, {
            'flag': 'bool', 'small': 'int16', 'ratio': 'float', 'value': 'double',
            'name': 'string', 'raw': 'binary', 'day': 'date32[day]', 'clock': 'time64[us]',
            'at': 'timestamp[us]', 'took': 'duration[us]', 'tags': 'list<item: string>',
            # A map as a struct of the keys its values hold.
            'attrs': 'struct<k: int64>',
            'point': 'struct<x: int64, y: int64>', 'doc': 'string', 'odd': 'string',
        })
        row = table.to_pylist()[0]
        self.assertEqual(row['point'], {'x': 1, 'y': 2})
        self.assertEqual(row['tags'], ['x', None])
        self.assertEqual(row['odd'], '10.0.0.1')
        self.assertEqual(table.to_pylist()[1], {name: None for name, _ in description})

    def test_nested_values_arrow_cannot_hold_are_text(self):
        # Mixed values in one array column: JSON text, not a failed load.
        table = trino_types.arrow_table([('mixed', 'array(json)')], [[[1, 'a']], [[{'b': 2}]]])
        self.assertEqual(str(table.schema.field('mixed').type), 'string')
        self.assertEqual(table.column('mixed').to_pylist(), ['[1, "a"]', '[{"b": 2}]'])


class ArrowColumnTypeTest(TestCase):
    """Columns of Arrow-backed frames take the Trino type of their Arrow type."""

    def test_arrow_columns(self):
        def arrow(values, data_type):
            return pd.Series(values, dtype=pd.ArrowDtype(data_type))

        cases = [
            (arrow([True], pa.bool_()), 'BOOLEAN'),
            (arrow([1], pa.int8()), 'TINYINT'),
            (arrow([1.5], pa.float32()), 'REAL'),
            (arrow([1.5], pa.float64()), 'DOUBLE'),
            (arrow([decimal.Decimal('1.25')], pa.decimal128(5, 2)), 'DECIMAL(5, 2)'),
            (arrow([decimal.Decimal('1')], pa.decimal256(50, 0)), 'VARCHAR'),
            (arrow([dt.date(2026, 1, 1)], pa.date32()), 'DATE'),
            (arrow([dt.timedelta(seconds=1)], pa.duration('us')), 'BIGINT'),
            (arrow([b'\x01'], pa.binary()), 'VARBINARY'),
            (arrow(['a'], pa.string()), 'VARCHAR'),
        ]
        for series, expected in cases:
            with self.subTest(expected=expected, dtype=str(series.dtype)):
                self.assertEqual(trino_types.column_type(series), expected)
        stamp = arrow([dt.datetime(2026, 1, 1)], pa.timestamp('us'))
        self.assertTrue(trino_types.column_type(stamp).startswith('TIMESTAMP('))
