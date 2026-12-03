"""
MySQL.load through the Rust blocks' client (column_atlas_native) against mysql-connector:
the same column types and values for every MySQL type, odd values included, with
exact_types, with polars, and by default (pandas read_sql's frame). MAGE_MYSQL_NATIVE_LOADS=off
is the Python path.
"""
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

ODD = """
CREATE TABLE odd (
  id int PRIMARY KEY, ti tinyint, tu tinyint unsigned, bi bigint, bu bigint unsigned,
  mi mediumint unsigned, y year, b9 bit(9), f float, db double, d decimal(10,2),
  dz decimal(30,10), dbig decimal(65,30), dt date, dtm datetime(6), ts timestamp(3) NULL,
  tm time(6), ch char(5), vc varchar(40), tx text, bn binary(4), bl blob,
  en enum('a','b'), st set('z','y','a'), js json, vbin varchar(10) COLLATE utf8mb4_bin
)"""

ROWS = [
    "(1, -128, 255, -9223372036854775808, 18446744073709551615, 16777215, 2155, b'100000001', "
    "3.14159265, 0.1, -12.50, 0.0000001000, 1.000000000000000000000000000001, '9999-12-31', "
    "'2026-01-02 03:04:05.000001', '2038-01-19 03:14:07.999', '-838:59:59', 'ab', "
    "'Zürich 🚀', 'it''s \\\\\\\\ tab', x'00ff1000', x'e29c93', 'b', 'a,z', "
    "'{\"b\": 1.10, \"a\": [1]}', 'Bin')",
    "(2, 0, 0, 0, 0, 0, 1901, b'0', 123456.789, 0.30000000000000004, 0, 0, 0, '0000-00-00', "
    "'0000-00-00 00:00:00', NULL, '00:00:00', '', '', '', x'61626364', x'', 'a', '', 'null', '')",
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
    "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
]


@pytest.fixture
def odd(my):
    with my.cursor() as cursor:
        cursor.execute("SET SESSION sql_mode = 'ALLOW_INVALID_DATES'")
        cursor.execute(ODD)
        for row in ROWS:
            cursor.execute(f'INSERT INTO odd VALUES {row}')
    return 'odd'


def load(mage_mysql, monkeypatch, native, query, **kwargs):
    monkeypatch.setenv('MAGE_MYSQL_NATIVE_LOADS', 'on' if native else 'off')
    return mage_mysql.load(query, verbose=False, **kwargs)


QUERIES = [
    'SELECT * FROM src ORDER BY id',
    'SELECT * FROM odd ORDER BY id',
    'SELECT NULL AS nothing, 1 AS one, 1.5 AS half, CAST(2 AS UNSIGNED) AS two',
    'SELECT * FROM odd WHERE id > 100',
]


@pytest.mark.parametrize('query', QUERIES)
def test_exact_types_load_the_same(mage_mysql, mysql_source, odd, monkeypatch, query):
    python = load(mage_mysql, monkeypatch, False, query, exact_types=True)
    rust = load(mage_mysql, monkeypatch, True, query, exact_types=True)
    assert getattr(mage_mysql, '_native', None) is not None, 'the native path did not run'
    assert list(rust.dtypes) == list(python.dtypes)
    pd.testing.assert_frame_equal(rust, python)


@pytest.mark.parametrize('query', QUERIES)
def test_polars_loads_the_same(mage_mysql, mysql_source, odd, monkeypatch, query):
    python = load(mage_mysql, monkeypatch, False, query, polars=True)
    rust = load(mage_mysql, monkeypatch, True, query, polars=True)
    assert rust.schema == python.schema
    assert rust.equals(python, null_equal=True)


def test_what_the_native_path_leaves_to_mysql_connector(mage_mysql, odd, monkeypatch):
    # A repeated column name fails as before (MySQL refuses it in the limited query).
    with pytest.raises(Exception, match='Duplicate column name'):
        load(mage_mysql, monkeypatch, True, 'SELECT id, id FROM odd', exact_types=True)
    # Changes not committed on the client's connection are seen: the query runs there.
    with mage_mysql.conn.cursor() as cursor:
        cursor.execute('START TRANSACTION')
        cursor.execute("INSERT INTO odd (id) VALUES (99)")
    frame = load(mage_mysql, monkeypatch, True, 'SELECT id FROM odd WHERE id = 99',
                 polars=True)
    assert frame['id'].to_list() == [99]
    mage_mysql.conn.rollback()


def test_decimals_past_38_digits(mage_mysql, odd, monkeypatch):
    with mage_mysql.conn.cursor() as cursor:
        cursor.execute('INSERT INTO odd (id, dbig) VALUES '
                       '(4, 12345678901234567890.000000000000000000000000000001)')
    mage_mysql.conn.commit()
    query = 'SELECT dbig, d FROM odd ORDER BY id'
    rust = load(mage_mysql, monkeypatch, True, query, exact_types=True)
    assert rust['dbig'].dtype == pd.ArrowDtype(pa.decimal256(50, 30))
    pd.testing.assert_frame_equal(rust, load(mage_mysql, monkeypatch, False, query,
                                             exact_types=True))
    rust = load(mage_mysql, monkeypatch, True, query, polars=True)
    assert rust.schema['dbig'] == pl.String
    assert rust.equals(load(mage_mysql, monkeypatch, False, query, polars=True),
                       null_equal=True)


DEFAULT_QUERIES = QUERIES + [
    'SELECT * FROM odd WHERE id < 3 ORDER BY id',
    'SELECT * FROM odd WHERE id = 3',
    "SELECT CAST('2026-02-31' AS DATE) AS bad, CAST(18446744073709551615 AS UNSIGNED) AS big,"
    " b'1111111111111111111111111111111111111111111111111111111111111111' + 0 AS bits,"
    " 0.1 + 0.2 AS dec_sum, 1e300 * 10 AS big_double",
    'SELECT bu FROM odd WHERE id < 3 UNION ALL SELECT 5',
]


def same_frames(rust, python):
    assert list(rust.dtypes) == list(python.dtypes)
    pd.testing.assert_frame_equal(rust, python, check_exact=True)
    for name in python.columns:
        if python[name].dtype == object:
            assert [type(v) for v in rust[name]] == [type(v) for v in python[name]], name


@pytest.mark.parametrize('query', DEFAULT_QUERIES)
def test_default_load_is_read_sql(mage_mysql, mysql_source, odd, monkeypatch, query):
    rust = load(mage_mysql, monkeypatch, True, query)
    assert getattr(mage_mysql, '_native', None) is not None, 'the native path did not run'
    python = load(mage_mysql, monkeypatch, False, query)
    mage_mysql.conn.rollback()
    same_frames(rust, python)


def test_default_load_reads_timestamps_in_the_session_time_zone(mage_mysql, odd, monkeypatch):
    query = 'SELECT id, ts FROM odd ORDER BY id'
    for zone in ('+05:30', '-08:00', '+00:00', 'SYSTEM'):
        with mage_mysql.conn.cursor() as cursor:
            cursor.execute('SET time_zone = %s', (zone,))
        rust = load(mage_mysql, monkeypatch, True, query)
        python = load(mage_mysql, monkeypatch, False, query)
        mage_mysql.conn.rollback()
        same_frames(rust, python)
    # The exact types still read TIMESTAMP in UTC on the same native connection (the
    # fixture's value depends on the server's zone: past 2038 in UTC it is a zero date).
    rust = load(mage_mysql, monkeypatch, True, query, exact_types=True)
    python = load(mage_mysql, monkeypatch, False, query, exact_types=True)
    mage_mysql.conn.rollback()
    pd.testing.assert_frame_equal(rust, python)
    assert str(rust['ts'].dtype) == 'timestamp[us, tz=UTC][pyarrow]'


def test_default_load_passes_read_sql_arguments_to_read_sql(mage_mysql, odd, monkeypatch):
    mage_mysql._native = None
    frame = load(mage_mysql, monkeypatch, True, 'SELECT id, dtm FROM odd ORDER BY id',
                 index_col='id')
    assert getattr(mage_mysql, '_native', None) is None
    assert frame.index.name == 'id'
