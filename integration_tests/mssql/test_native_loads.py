"""
MSSQL.load with exact_types and polars: the Rust blocks' client (column_atlas_native, TDS
without an ODBC driver) reads the query into typed columns, on Babelfish for PostgreSQL. The
values are those pymssql reads.
"""
import datetime as dt
import decimal

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

TYPED = '''CREATE TABLE {schema}.typed (
    id INT PRIMARY KEY, tiny TINYINT, small SMALLINT, big BIGINT, flag BIT, r REAL,
    f FLOAT, amount DECIMAL(12, 3), price MONEY, label NVARCHAR(40), code CHAR(3),
    guid UNIQUEIDENTIFIER, raw VARBINARY(8), day DATE, at DATETIME2(6),
    at_offset DATETIMEOFFSET(6))'''

ROWS = [
    "(1, 255, -32768, 9007199254740993, 1, 1.5, 0.1, 12345.678, 1.2345, N'Zürich ñ', 'abc', "
    "'6F9619FF-8B86-D011-B42D-00C04FC964FF', 0x00FF10, '2024-01-02', "
    "'2024-01-02 03:04:05.123456', '2024-01-02 03:04:05.5 +02:00')",
    '(2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '
    'NULL)',
]


@pytest.fixture
def typed(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    with connection.cursor() as cursor:
        cursor.execute(TYPED.format(schema=schema))
        for row in ROWS:
            cursor.execute(f'INSERT INTO {schema}.typed VALUES {row}')
    return f'{schema}.typed'


@pytest.fixture
def loader(mssql_settings):
    from mage_ai.io.mssql import MSSQL

    with MSSQL(**mssql_settings, verbose=False) as connected:
        yield connected


def test_exact_types_keep_each_column_type(loader, typed):
    frame = loader.load(f'SELECT * FROM {typed} ORDER BY id', exact_types=True)
    types = {name: dtype.pyarrow_dtype for name, dtype in frame.dtypes.items()}
    assert types['id'] == pa.int32()
    assert types['tiny'] == pa.uint8()
    assert types['small'] == pa.int16()
    assert types['big'] == pa.int64()
    assert types['flag'] == pa.bool_()
    assert types['r'] == pa.float32()
    assert types['f'] == pa.float64()
    assert types['amount'] == pa.decimal128(38, 3)
    assert types['price'] == pa.decimal128(38, 4)
    assert pa.types.is_large_string(types['label']) or pa.types.is_string(types['label'])
    assert pa.types.is_timestamp(types['at']) and types['at'].tz is None
    assert str(types['at_offset'].tz) == 'UTC'
    first = frame.iloc[0]
    # An integer past 2**53 keeps every digit; NULLs keep the column's type.
    assert first['big'] == 9007199254740993
    assert pd.isna(frame.iloc[1]['big']) and types['big'] == pa.int64()
    assert first['amount'] == decimal.Decimal('12345.678')
    assert first['price'] == decimal.Decimal('1.2345')
    assert first['label'] == 'Zürich ñ'
    assert first['code'] == 'abc'
    assert first['guid'] == '6F9619FF-8B86-D011-B42D-00C04FC964FF'
    assert first['raw'] == b'\x00\xff\x10'
    assert first['day'] == dt.date(2024, 1, 2)
    assert first['at'] == pd.Timestamp('2024-01-02 03:04:05.123456')
    assert first['at_offset'] == pd.Timestamp('2024-01-02 01:04:05.5', tz='UTC')


def test_polars_and_the_values_pymssql_reads(loader, typed, mssql_schema):
    _, connection = mssql_schema
    frame = loader.load(f'SELECT id, big, amount, label, at FROM {typed} ORDER BY id',
                        polars=True)
    assert isinstance(frame, pl.DataFrame)
    assert frame.schema['amount'] == pl.Decimal(38, 3)
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT id, big, amount, label, at FROM {typed} ORDER BY id')
        expected = [tuple(row) for row in cursor.fetchall()]
    assert frame.rows() == expected


def test_params_and_unknown_tables_say_why(loader, typed):
    with pytest.raises(ValueError, match='takes no params'):
        loader.load(f'SELECT * FROM {typed} WHERE id = %s', exact_types=True, params=(1,))
    with pytest.raises(Exception, match='no_such_table'):
        loader.load('SELECT * FROM no_such_table', polars=True)
