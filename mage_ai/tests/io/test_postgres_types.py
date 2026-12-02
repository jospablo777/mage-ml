"""Values in PostgreSQL's text input format, as the Postgres client's COPY writes them."""
import datetime
import decimal

import numpy as np
import pandas as pd

from mage_ai.io.postgres_types import copy_text, render_value
from mage_ai.tests.base_test import TestCase


class RenderValueTest(TestCase):
    def test_missing_values_are_null_and_nan_only_when_asked(self):
        for missing in (None, pd.NA, pd.NaT):
            with self.subTest(missing=missing):
                self.assertIsNone(render_value(missing, 'text'))
        self.assertIsNone(render_value(float('nan'), 'double precision', nan_is_null=True))
        self.assertEqual(render_value(float('nan'), 'double precision'), 'NaN')

    def test_numbers_keep_every_digit(self):
        self.assertEqual(render_value(2**63 - 1, 'bigint'), str(2**63 - 1))
        self.assertEqual(render_value(np.int32(7), 'integer'), '7')
        self.assertEqual(render_value(3.0, 'integer'), '3')
        self.assertEqual(render_value(decimal.Decimal('4'), 'bigint'), '4')
        self.assertEqual(render_value(True, 'smallint'), '1')
        self.assertEqual(render_value(decimal.Decimal('1.10'), 'numeric(10, 2)'), '1.10')
        self.assertEqual(render_value(0.1, 'double precision'), '0.1')
        self.assertEqual(render_value(np.float32(1.5), 'real'), '1.5')
        self.assertEqual(render_value(float('inf'), 'double precision'), 'Infinity')
        self.assertEqual(render_value(float('-inf'), 'numeric'), '-Infinity')
        self.assertEqual(render_value(5, 'numeric'), '5')
        self.assertEqual(render_value(False, 'numeric'), '0')

    def test_booleans_dates_times_and_intervals(self):
        self.assertEqual(render_value(np.bool_(True), 'boolean'), 'true')
        self.assertEqual(render_value(False, 'boolean'), 'false')
        at = datetime.datetime(2026, 12, 1, 8, 30, tzinfo=datetime.timezone.utc)
        self.assertEqual(render_value(at, 'timestamp with time zone'),
                         '2026-12-01 08:30:00+00:00')
        self.assertEqual(render_value(np.datetime64('2026-12-01T08:30'), 'timestamp'),
                         '2026-12-01 08:30:00')
        self.assertEqual(render_value(datetime.date(2026, 12, 1), 'timestamp'), '2026-12-01')
        self.assertEqual(render_value(datetime.date(2026, 12, 1), 'date'), '2026-12-01')
        self.assertEqual(render_value(datetime.time(8, 30), 'time'), '08:30:00')
        self.assertEqual(render_value(datetime.timedelta(days=1, seconds=2, microseconds=3),
                                      'interval'), '1 days 2 seconds 3 microseconds')
        self.assertEqual(render_value(pd.Timedelta(seconds=90), 'interval'),
                         '0 days 90 seconds 0 microseconds')
        self.assertEqual(render_value(np.timedelta64(1, 's'), 'interval'),
                         '0 days 1 seconds 0 microseconds')
        self.assertEqual(render_value('1 hour', 'interval'), '1 hour')

    def test_json_bytes_and_text(self):
        # A string that parses is JSON text already (how Polars frames carry JSON).
        self.assertEqual(render_value('{"a": 1}', 'jsonb'), '{"a": 1}')
        self.assertEqual(render_value('plain', 'json'), '"plain"')
        self.assertEqual(render_value({'a': decimal.Decimal('1.10'), 'b': float('nan')}, 'jsonb'),
                         '{"a": 1.10, "b": null}')
        self.assertEqual(render_value(np.array([1, 2]), 'jsonb'), '[1, 2]')
        self.assertEqual(render_value(b'\x00\xff', 'bytea'), '\\x00ff')
        self.assertEqual(render_value(memoryview(b'\x01'), 'bytea'), '\\x01')
        self.assertEqual(render_value('é', 'bytea'), '\\xc3a9')
        self.assertEqual(render_value(b'caf\xc3\xa9', 'text'), 'café')
        self.assertEqual(render_value({'a': 1}, 'text'), '{"a": 1}')
        self.assertEqual(render_value(2.5, 'text'), '2.5')
        self.assertEqual(render_value(7, 'text'), '7')

    def test_arrays_quote_their_elements_and_nest(self):
        self.assertEqual(render_value(['a', 'b"c', None], 'text[]'), '{"a","b\\"c",NULL}')
        self.assertEqual(render_value([[1, 2], [3, None]], 'integer[]'),
                         '{{"1","2"},{"3",NULL}}')
        self.assertEqual(render_value(np.array([1.5]), 'double precision[]'), '{"1.5"}')
        self.assertEqual(render_value('{1,2}', 'integer[]'), '{1,2}')


class CopyTextTest(TestCase):
    def test_rows_are_tab_separated_with_escapes_and_null_marks(self):
        text = copy_text([['a', None, 'tab\there'], ['1', '2', 'line\nbreak\\']])
        self.assertEqual(text, 'a\t1\n\\N\t2\ntab\\there\tline\\nbreak\\\\\n')
        self.assertEqual(copy_text([]), '')


class Column:
    """A psycopg2 column description: name, type OID, and numeric precision and scale."""

    def __init__(self, name, type_code, precision=None, scale=None):
        self.name, self.type_code, self.precision, self.scale = name, type_code, precision, scale


class Cursor:
    def __init__(self, description, rows):
        self.description = description
        self._rows = rows

    def fetchall(self):
        return self._rows


UTC = datetime.timezone.utc
COLUMNS = [
    Column('id', 20), Column('ratio', 701), Column('ok', 16), Column('name', 25),
    Column('raw', 17), Column('at', 1114), Column('at_utc', 1184), Column('took', 1186),
    Column('amount', 1700, 10, 2), Column('day', 1082), Column('mood', 99999),
    Column('tags', 1009), Column('doc', 3802), Column('clock', 1266),
]
ROWS = [
    (2**62 + 1, 1.5, True, 'a', memoryview(b'\x01'), datetime.datetime(2026, 12, 1, 8),
     datetime.datetime(2026, 12, 1, 8, tzinfo=UTC), datetime.timedelta(seconds=5),
     decimal.Decimal('12.34'), datetime.date(2026, 12, 1), 'happy', ['x', None],
     {'k': 1}, datetime.time(8, tzinfo=UTC)),
    (None, None, None, None, None, None, None, None, None, None, None, None, None, None),
]


class FrameFromCursorTest(TestCase):
    """Each column typed from its PostgreSQL type, not from the Python values."""

    def test_pandas_columns_keep_integers_exact_and_nulls_missing(self):
        from mage_ai.io.postgres_types import frame_from_cursor

        frame = frame_from_cursor(Cursor(COLUMNS, ROWS))
        dtypes = {name: str(dtype) for name, dtype in frame.dtypes.items()}
        self.assertEqual(dtypes['id'], 'Int64')
        self.assertEqual(dtypes['ratio'], 'Float64')
        self.assertEqual(dtypes['ok'], 'boolean')
        self.assertEqual(dtypes['at'], 'datetime64[us]')
        self.assertEqual(dtypes['at_utc'], 'datetime64[us, UTC]')
        self.assertEqual(dtypes['took'], 'timedelta64[us]')
        self.assertEqual(dtypes['amount'], 'object')
        self.assertEqual(frame['id'][0], 2**62 + 1)
        self.assertEqual(frame['raw'][0], b'\x01')
        self.assertEqual(frame['amount'][0], decimal.Decimal('12.34'))
        # A type psycopg2 returns as text (an enum) is a string column.
        self.assertEqual(frame['mood'][0], 'happy')
        self.assertTrue(pd.isna(frame['id'][1]))

    def test_float_columns_keep_nan_apart_from_null(self):
        from mage_ai.io.postgres_types import frame_from_cursor

        frame = frame_from_cursor(Cursor([Column('a', 701), Column('b', 701)],
                                         [(1.0, float('nan')), (2.0, None)]))
        self.assertEqual(str(frame['a'].dtype), 'float64')
        # NaN and NULL both in one column: Python objects, so neither becomes the other.
        self.assertEqual(str(frame['b'].dtype), 'object')
        self.assertTrue(frame['b'][0] != frame['b'][0])
        self.assertIsNone(frame['b'][1])

    def test_polars_columns_take_exact_types(self):
        import polars as pl

        from mage_ai.io.postgres_types import frame_from_cursor

        # Postgres.load keeps JSON as text on the Polars path (register_default_json).
        doc = [c.name for c in COLUMNS].index('doc')
        rows = [row[:doc] + ('{"k": 1}' if row[doc] else None,) + row[doc + 1:] for row in ROWS]
        frame = frame_from_cursor(Cursor(COLUMNS, rows), polars=True)
        schema = dict(frame.schema)
        self.assertEqual(schema['id'], pl.Int64)
        self.assertEqual(schema['amount'], pl.Decimal(10, 2))
        self.assertEqual(schema['raw'], pl.Binary)
        self.assertEqual(schema['at_utc'], pl.Datetime('us', 'UTC'))
        self.assertEqual(schema['tags'], pl.List(pl.String))
        self.assertEqual(schema['clock'], pl.String)
        self.assertEqual(schema['mood'], pl.String)
        self.assertEqual(frame['amount'][0], decimal.Decimal('12.34'))
        self.assertEqual(frame['tags'][0].to_list(), ['x', None])
        self.assertEqual(frame['doc'][0], '{"k": 1}')

    def test_polars_decimals_beyond_38_digits_or_not_finite_stay_text(self):
        import polars as pl

        from mage_ai.io.postgres_types import frame_from_cursor

        wide = decimal.Decimal('1' * 40)
        frame = frame_from_cursor(Cursor(
            [Column('wide', 1700), Column('nan', 1700), Column('fit', 1700),
             Column('amounts', 1231), Column('grid', 1007)],
            [(wide, decimal.Decimal('NaN'), decimal.Decimal('1.5'),
              [decimal.Decimal('1.1')], [[1, 2], [3, 4]])],
        ), polars=True)
        self.assertEqual(frame.schema['wide'], pl.String)
        self.assertEqual(frame['wide'][0], str(wide))
        self.assertEqual(frame['nan'][0], 'NaN')
        self.assertEqual(frame.schema['fit'], pl.Decimal(2, 1))
        # numeric arrays as text, and a two-dimensional array as nested lists.
        self.assertEqual(frame['amounts'][0].to_list(), ['1.1'])
        self.assertEqual(frame['grid'][0].to_list(), [[1, 2], [3, 4]])

    def test_an_empty_result_keeps_its_columns(self):
        from mage_ai.io.postgres_types import frame_from_cursor

        self.assertEqual(list(frame_from_cursor(Cursor([Column('id', 20)], [])).columns), ['id'])
        self.assertTrue(frame_from_cursor(Cursor([], [])).empty)
