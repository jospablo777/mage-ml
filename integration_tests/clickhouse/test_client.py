"""
Mage's ClickHouse client (mage_ai.io.clickhouse) against ClickHouse 25.8.
"""
import datetime as dt
import decimal
import uuid

import pandas as pd
import polars as pl
import pytest


def column_types(ch, table):
    return dict(ch.query(
        'SELECT name, type FROM system.columns WHERE database = currentDatabase() '
        'AND table = {table:String} ORDER BY position',
        parameters=dict(table=table),
    ).result_rows)


def rows(ch, table):
    return ch.query(f'SELECT * FROM `{table}` ORDER BY id').result_rows


def test_column_types_hold_every_value(mage_clickhouse, ch):
    """
    Nullable Int64, int32 and uint64 columns became String, uint64 values failed to
    insert, dates, decimals and UUIDs failed, and datetimes lost their microseconds.
    """
    key = uuid.UUID('12345678-1234-5678-1234-567812345678')
    frame = pd.DataFrame({
        'id': [1, 2],
        'big': pd.array([2**53 + 1, None], dtype='Int64'),
        'i32': pd.Series([-(2**31), 2**31 - 1], dtype='int32'),
        'u64': pd.Series([2**64 - 1, 0], dtype='uint64'),
        'f32': pd.Series([1.5, -0.25], dtype='float32'),
        'f': [1.5, None],
        'flag': pd.array([True, None], dtype='boolean'),
        'text': pd.Series(['ñ "q" \'s\'', None], dtype='str'),
        'day': [dt.date(1900, 1, 1), None],
        'at': pd.to_datetime(['2024-01-01 12:00:00.123456', None]),
        'zoned': pd.to_datetime(['2024-07-01 12:00:00.000001', None]).tz_localize(
            'America/New_York',
        ),
        'amount': [decimal.Decimal('12345678901234567890.123456789'), None],
        'huge': pd.Series([2**100, None], dtype=object),
        'key': [key, None],
        'span': pd.to_timedelta(['1.5 s', None]),
        'doc': [{'a': [1, None], 'b': 'x'}, None],
        'tags': [['a', 'b'], None],
    })

    mage_clickhouse.export(frame, 't', if_exists='replace', verbose=False)

    assert column_types(ch, 't') == {
        'id': 'Nullable(Int64)', 'big': 'Nullable(Int64)', 'i32': 'Nullable(Int32)',
        'u64': 'Nullable(UInt64)', 'f32': 'Nullable(Float32)', 'f': 'Nullable(Float64)',
        'flag': 'Nullable(Bool)', 'text': 'Nullable(String)', 'day': 'Nullable(Date32)',
        'at': 'Nullable(DateTime64(6))', 'zoned': "Nullable(DateTime64(6, 'America/New_York'))",
        'amount': 'Nullable(Decimal(29, 9))', 'huge': 'Nullable(Int128)',
        'key': 'Nullable(UUID)', 'span': 'Nullable(Int64)', 'doc': 'Nullable(String)',
        'tags': 'Nullable(String)',
    }
    first, second = rows(ch, 't')
    assert first == (
        1, 2**53 + 1, -(2**31), 2**64 - 1, 1.5, 1.5, True, 'ñ "q" \'s\'',
        dt.date(1900, 1, 1), dt.datetime(2024, 1, 1, 12, 0, 0, 123456),
        # The instant, in the column's zone (CH-B2).
        dt.datetime(2024, 7, 1, 16, 0, 0, 1, tzinfo=dt.timezone.utc),
        decimal.Decimal('12345678901234567890.123456789'), 2**100, key,
        # ClickHouse has no duration type; durations are stored in microseconds.
        1_500_000,
        '{"a": [1, null], "b": "x"}', '["a", "b"]',
    )
    assert second[:2] == (2, None) and set(second[2:]) <= {None, 2**31 - 1, 0, -0.25}


def test_tables_keep_their_data_on_disk(mage_clickhouse, ch):
    """The Memory engine kept tables in RAM only, so a restart of ClickHouse emptied them."""
    mage_clickhouse.export(pd.DataFrame({'id': [1]}), 't', verbose=False)

    engine = ch.query(
        "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't'",
    ).result_rows[0][0]
    assert engine == 'MergeTree'


def test_column_names_with_spaces_and_keywords(mage_clickhouse, ch):
    frame = pd.DataFrame({'id': [1], 'my col': ['a'], 'select': [2], 'back`tick': [3]})

    mage_clickhouse.export(frame, 'odd table', verbose=False)

    assert list(column_types(ch, 'odd table')) == ['id', 'my col', 'select', 'back`tick']
    assert rows(ch, 'odd table') == [(1, 'a', 2, 3)]


def test_write_policies(mage_clickhouse, ch):
    first = pd.DataFrame({'id': [1, 2]})
    second = pd.DataFrame({'id': [3]})

    mage_clickhouse.export(first, 't', verbose=False)
    mage_clickhouse.export(second, 't', if_exists='append', verbose=False)
    assert rows(ch, 't') == [(1,), (2,), (3,)]

    mage_clickhouse.export(second, 't', if_exists='replace', verbose=False)
    assert rows(ch, 't') == [(3,)]

    with pytest.raises(ValueError, match='already exists'):
        mage_clickhouse.export(second, 't', if_exists='fail', verbose=False)


def test_appends_convert_values_for_the_existing_columns(mage_clickhouse, ch):
    ch.command(
        'CREATE TABLE t (id Int64, doc Nullable(String), span Nullable(Int64)) '
        'ENGINE = MergeTree ORDER BY id',
    )
    frame = pd.DataFrame({'id': [1], 'doc': [{'a': 1}], 'span': pd.to_timedelta(['2 ms'])})

    mage_clickhouse.export(frame, 't', if_exists='append', verbose=False)

    assert rows(ch, 't') == [(1, '{"a": 1}', 2000)]


def test_polars_frames(mage_clickhouse, ch):
    frame = pl.DataFrame({
        'id': [1, 2],
        'big': pl.Series([2**63 - 1, None], dtype=pl.Int64),
        'huge': pl.Series([2**100, None], dtype=pl.Int128),
        'amount': pl.Series([decimal.Decimal('1.10'), None], dtype=pl.Decimal(10, 2)),
        'at': pl.Series([dt.datetime(2024, 1, 1, 0, 0, 0, 1), None], dtype=pl.Datetime('us')),
        'day': pl.Series([dt.date(2024, 2, 29), None]),
    })

    mage_clickhouse.export(frame.lazy(), 't', verbose=False)

    assert rows(ch, 't') == [
        (1, 2**63 - 1, 2**100, decimal.Decimal('1.10'), dt.datetime(2024, 1, 1, 0, 0, 0, 1),
         dt.date(2024, 2, 29)),
        (2, None, None, None, None, None),
    ]


def test_load(mage_clickhouse, ch):
    ch.command(
        'CREATE TABLE t (id Int64, n Nullable(Int64), at DateTime64(6)) '
        'ENGINE = MergeTree ORDER BY id',
    )
    ch.command("INSERT INTO t VALUES (1, 9007199254740993, '2024-01-01 00:00:00.000001'), "
               "(2, NULL, '2024-01-02 00:00:00')")

    frame = mage_clickhouse.load(f'SELECT * FROM {ch.database}.t ORDER BY id', verbose=False)

    assert frame['n'].tolist() == [2**53 + 1, pd.NA]
    assert frame['at'][0] == pd.Timestamp('2024-01-01 00:00:00.000001')


def test_load_keeps_the_zone_a_column_defines(mage_clickhouse, ch):
    """
    A DateTime64(6, 'UTC') column came back without its zone while a New York column kept
    its own, so a frame written with a UTC column came back naive.
    """
    frame = pd.DataFrame({
        'id': [1, 2],
        'utc': pd.to_datetime(['2024-03-10 06:59:59', '2024-03-10 07:00:00']).tz_localize('UTC'),
        'plain': pd.to_datetime(['2024-03-10 01:00:00', '2024-03-10 02:30:00']),
    })
    mage_clickhouse.export(frame, 't', if_exists='replace', verbose=False)
    ch.command("ALTER TABLE t ADD COLUMN ny DateTime64(6, 'America/New_York') "
               "DEFAULT toDateTime64(utc, 6, 'America/New_York')")

    loaded = mage_clickhouse.load(
        f'SELECT id, utc, plain, ny FROM {ch.database}.t ORDER BY id', verbose=False,
    )

    assert str(loaded['utc'].dt.tz) == 'UTC'
    assert loaded['utc'].tolist() == frame['utc'].tolist()
    assert loaded['plain'].dt.tz is None
    assert loaded['plain'].tolist() == frame['plain'].tolist()
    assert str(loaded['ny'].dt.tz) == 'America/New_York'
    assert loaded['ny'].tolist() == frame['utc'].tolist()
    assert [value.hour for value in loaded['ny']] == [1, 3]


def test_a_zoned_column_keeps_its_zone_and_its_instants(mage_clickhouse, ch):
    """A column in America/Chicago was created in UTC: the same instants, another zone (CH-B2)."""
    at = pd.to_datetime(['2026-12-20 10:00:00.123456']).tz_localize('America/Chicago')
    mage_clickhouse.export(pd.DataFrame({'id': [1], 'at': at}), 'zoned', if_exists='replace',
                           verbose=False)
    assert column_types(ch, 'zoned')['at'] == "Nullable(DateTime64(6, 'America/Chicago'))"
    loaded = mage_clickhouse.load('SELECT at FROM zoned', verbose=False)['at'].iloc[0]
    assert loaded == at[0]
    assert str(loaded.tz) == 'America/Chicago'


def test_bytes_are_written_as_bytes(mage_clickhouse, ch):
    """FixedString values read as bytes and exported came back as hex text (CH-B1)."""
    ch.command('DROP TABLE IF EXISTS fixed')
    ch.command("CREATE TABLE fixed (id Int32, code FixedString(3)) ENGINE = MergeTree "
               "ORDER BY id")
    ch.command("INSERT INTO fixed VALUES (1, 'abc')")
    frame = mage_clickhouse.load('SELECT * FROM fixed', verbose=False)
    mage_clickhouse.export(frame, 'fixed_copy', if_exists='replace', verbose=False)
    assert ch.query('SELECT code FROM fixed_copy').result_rows[0][0] in ('abc', b'abc')
    assert ch.query("SELECT count() FROM fixed_copy WHERE code = 'abc'").result_rows[0][0] == 1


def test_ip_addresses_and_uuids_keep_their_types(mage_clickhouse, ch):
    """IPv4 and IPv6 values read as ipaddress objects and exported became String columns of
    their text (CH-2)."""
    ch.command('DROP TABLE IF EXISTS addresses')
    ch.command('CREATE TABLE addresses (id Int32, v4 IPv4, v6 IPv6, u UUID) '
               'ENGINE = MergeTree ORDER BY id')
    ch.command("INSERT INTO addresses VALUES (1, '10.0.0.1', '2001:db8::1', "
               "'6f1c2b0e-8a8f-4c4e-9a2e-0f1d2c3b4a59'), (2, '192.168.1.20', '::1', "
               "'00000000-0000-0000-0000-000000000001')")
    frame = mage_clickhouse.load('SELECT * FROM addresses', verbose=False)
    mage_clickhouse.export(frame, 'addresses_copy', if_exists='replace', verbose=False)
    types = column_types(ch, 'addresses_copy')
    assert (types['v4'], types['v6'], types['u']) == (
        'Nullable(IPv4)', 'Nullable(IPv6)', 'Nullable(UUID)'), types
    assert rows(ch, 'addresses_copy') == rows(ch, 'addresses')


def test_tuples_keep_their_types(mage_clickhouse, ch):
    """Tuples read from Tuple columns were exported as JSON text ('[1, "a"]'), or as arrays
    when their elements shared a type (CH-2)."""
    ch.command('DROP TABLE IF EXISTS pairs')
    ch.command('CREATE TABLE pairs (id Int32, t Tuple(Int32, String), '
               'same Tuple(Int64, Int64)) ENGINE = MergeTree ORDER BY id')
    ch.command("INSERT INTO pairs VALUES (1, (1, 'a'), (5, 6)), (2, (-2, 'b'), (7, 8))")
    frame = mage_clickhouse.load('SELECT * FROM pairs', verbose=False)
    mage_clickhouse.export(frame, 'pairs_copy', if_exists='replace', verbose=False)
    types = column_types(ch, 'pairs_copy')
    assert (types['t'], types['same']) == ('Tuple(Int64, String)', 'Tuple(Int64, Int64)'), types
    assert rows(ch, 'pairs_copy') == [(1, (1, 'a'), (5, 6)), (2, (-2, 'b'), (7, 8))]


def test_a_replace_swaps_the_table_at_once_and_a_failed_one_changes_nothing(
    mage_clickhouse, ch,
):
    """
    A replace dropped the table, then created and filled it: readers found no table, and
    a failed insert left it empty (CH-B4). The new rows go to a staging table first.
    """
    from unittest.mock import patch

    mage_clickhouse.export(pd.DataFrame({'id': [1, 2]}), 'swapped', if_exists='replace',
                           verbose=False)
    seen = []
    client = mage_clickhouse.client

    def reading_while(real):
        def insert(*args, **kwargs):
            # While the new rows are written, the table still answers with the old ones.
            seen.append(ch.query('SELECT count() FROM swapped').result_rows[0][0])
            return real(*args, **kwargs)
        return insert

    with patch.object(client, 'insert_df', side_effect=reading_while(client.insert_df)), \
            patch.object(client, 'insert_arrow', side_effect=reading_while(client.insert_arrow)):
        mage_clickhouse.export(pd.DataFrame({'id': [7, 8, 9]}), 'swapped',
                               if_exists='replace', verbose=False)
    assert seen == [2]
    assert [r[0] for r in rows(ch, 'swapped')] == [7, 8, 9]

    with patch.object(client, 'insert_df', side_effect=RuntimeError('cut')), \
            patch.object(client, 'insert_arrow', side_effect=RuntimeError('cut')):
        with pytest.raises(RuntimeError):
            mage_clickhouse.export(pd.DataFrame({'id': [1]}), 'swapped', if_exists='replace',
                                   verbose=False)
    assert [r[0] for r in rows(ch, 'swapped')] == [7, 8, 9]
    left = ch.query("SELECT count() FROM system.tables WHERE database = currentDatabase() "
                    "AND name LIKE 'swapped__mage_replace_%'").result_rows[0][0]
    assert left == 0


ARROW_TYPES = [
    'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64', 'Float32',
    'Float64', 'String', 'Bool', 'Date', 'Date32', "DateTime('UTC')", 'DateTime',
    "DateTime64(3, 'America/Chicago')", 'DateTime64(6)', 'DateTime64(9)', 'Decimal(18, 4)',
    'Decimal(38, 10)', 'LowCardinality(String)', 'LowCardinality(Nullable(String))',
]


def test_loads_through_arrow_make_the_frame_query_df_makes(mage_clickhouse, ch):
    """
    Loads go through Arrow when every column converts to what query_df makes (CH-P1: a
    million rows in 0.26 s, not 3.1 s). Random values, nulls included, give the same frame,
    column types and all, either way.
    """
    from pandas.testing import assert_frame_equal, assert_series_equal

    from mage_ai.io import clickhouse_arrow

    columns = []
    for i, clickhouse_type in enumerate(ARROW_TYPES):
        columns.append(f'c{i} {clickhouse_type}')
        if not clickhouse_type.startswith('LowCardinality'):
            columns.append(f'n{i} Nullable({clickhouse_type})')
    ch.command('DROP TABLE IF EXISTS arrow_parity')
    ch.command(f"CREATE TABLE arrow_parity ({', '.join(columns)}) ENGINE = MergeTree "
               'ORDER BY tuple()')
    ch.command('INSERT INTO arrow_parity SELECT * FROM generateRandom(1, 10, 2) LIMIT 2000')
    query = 'SELECT * FROM arrow_parity ORDER BY c3'

    described = ch.query(f'DESCRIBE ({query})').result_rows
    convert = clickhouse_arrow.converters([(row[0], row[1]) for row in described])
    # One column of each kind query_df keeps as objects goes back to query_df.
    assert convert is None
    left_to_query_df = ('Nullable(Bool)',)
    supported = [c for c in columns
                 if not c.split(' ', 1)[1].startswith(left_to_query_df)]
    names = ', '.join(c.split(' ')[0] for c in supported)
    query = f'SELECT {names} FROM arrow_parity ORDER BY c3, c4'
    described = ch.query(f'DESCRIBE ({query})').result_rows
    assert clickhouse_arrow.converters([(row[0], row[1]) for row in described]) is not None

    through_arrow = mage_clickhouse.load(query, verbose=False)
    through_df = ch.query_df(mage_clickhouse._enforce_limit(query, 10_000_000))
    zoned = [c.split(' ')[0] for c in supported
             if c.split(' ', 1)[1].startswith("Nullable(DateTime64(3, 'America")]
    # query_df makes an object column of a zoned Nullable column with a null; Arrow keeps
    # datetime64 with NaT: the same instants.
    for name in zoned:
        assert str(through_arrow[name].dtype) == 'datetime64[ms, America/Chicago]'
        expected = pd.to_datetime(through_df[name], utc=True).dt.tz_convert(
            'America/Chicago').dt.as_unit('ms')
        assert through_df[name].isna().any(), 'random rows include nulls'
        assert_series_equal(through_arrow[name], expected, check_names=False)
    assert_frame_equal(through_arrow.drop(columns=zoned), through_df.drop(columns=zoned))


def test_plain_frames_insert_through_arrow_as_insert_df_would(mage_clickhouse, ch):
    """
    Frames of plain columns go in as Arrow (CH-P1: a million rows in 0.25 s, not 0.68 s).
    Each value, nulls included, lands as insert_df writes it.
    """
    from unittest.mock import patch

    from mage_ai.io import clickhouse_arrow

    frame = pd.DataFrame({
        'id': pd.array([1, 2, 3], dtype='Int64'),
        'small': pd.Series([-1, 0, 127], dtype='int8'),
        'big': pd.Series([2**64 - 1, 0, 5], dtype='uint64'),
        'x': [1.5, float('nan'), -0.0],
        'f32': pd.Series([1.25, None, 3.5], dtype='float32'),
        'flag': [True, False, True],
        'name': pd.Series(['ñ', None, 'z'], dtype='string'),
        'at': pd.to_datetime(['2026-01-01 00:00:00.000001', None, '1900-01-01 00:00:00.000000']),
        'zoned': pd.to_datetime(['2026-06-01 12:00', None, '2026-12-01 12:00']).tz_localize(
            'America/Chicago'),
    })
    calls = []
    real = clickhouse_arrow.arrow_table

    def watched(*args, **kwargs):
        table = real(*args, **kwargs)
        calls.append(table is not None)
        return table

    with patch.object(clickhouse_arrow, 'arrow_table', side_effect=watched):
        mage_clickhouse.export(frame, 'through_arrow', if_exists='replace', verbose=False)
    with patch.object(clickhouse_arrow, 'arrow_table', return_value=None):
        mage_clickhouse.export(frame, 'through_df', if_exists='replace', verbose=False)
    assert calls == [True]
    assert rows(ch, 'through_arrow') == rows(ch, 'through_df')
    # Under each null, 0 as insert_df writes: Arrow kept NaT (the smallest int64) there, and
    # clickhouse-connect crashed the process reading those rows.
    under = 'SELECT toInt64(toUnixTimestamp64Micro(assumeNotNull(at))) FROM {} ORDER BY id'
    assert ch.query(under.format('through_arrow')).result_rows == \
        ch.query(under.format('through_df')).result_rows
    assert column_types(ch, 'through_arrow') == column_types(ch, 'through_df')


def test_lists_and_dicts_become_arrays_and_maps(mage_clickhouse, ch):
    """
    Columns of lists and dicts were stored as JSON text (CH-B3). Without a null among them
    they become Array and Map columns, read back as lists and dicts. A column with a null
    stays text: ClickHouse arrays and maps cannot be Nullable.
    """
    frame = pd.DataFrame({
        'id': [1, 2],
        'tags': [['a', 'b'], []],
        'scores': [[1.5, None], [2.0]],
        'grid': [[[1, 2], [3]], [[4]]],
        'counts': [{'x': 1}, {'y': 2, 'z': 3}],
        'maybe': [['a'], None],
    })
    mage_clickhouse.export(frame, 'composite', if_exists='replace', verbose=False)
    assert column_types(ch, 'composite') == {
        'id': 'Nullable(Int64)', 'tags': 'Array(String)', 'scores': 'Array(Nullable(Float64))',
        'grid': 'Array(Array(Int64))', 'counts': 'Map(String, Int64)',
        'maybe': 'Nullable(String)',
    }
    assert rows(ch, 'composite') == [
        (1, ['a', 'b'], [1.5, None], [[1, 2], [3]], {'x': 1}, '["a"]'),
        (2, [], [2.0], [[4]], {'y': 2, 'z': 3}, None),
    ]
    # An append with a null into an array column writes an empty array.
    mage_clickhouse.export(pd.DataFrame({'id': [3], 'tags': [None]}), 'composite',
                           verbose=False)
    assert ch.query('SELECT tags FROM composite WHERE id = 3').result_rows == [([],)]


def test_rows_written_by_key(mage_clickhouse, ch):
    """
    export() had no upsert; a rerun wrote every row again (CH-G3). With unique_constraints,
    UPDATE replaces the rows of the frame's keys and IGNORE keeps them, without FINAL.
    """
    def by_key(frame, method, table='keyed'):
        mage_clickhouse.export(frame, table, unique_constraints=['id'],
                               unique_conflict_method=method, verbose=False)

    by_key(pd.DataFrame({'id': [1, 2], 'v': ['a', 'b']}), 'UPDATE')
    engine = ch.query("SELECT engine_full FROM system.tables WHERE database = "
                      "currentDatabase() AND name = 'keyed'").result_rows[0][0]
    assert engine.startswith('ReplacingMergeTree') and 'ORDER BY id' in engine
    assert column_types(ch, 'keyed')['id'] == 'Int64'

    # The last row of a key in the frame wins; key 2 is replaced, 3 added, 1 kept.
    by_key(pd.DataFrame({'id': [2, 3, 2], 'v': ['old', 'c', 'B']}), 'UPDATE')
    assert rows(ch, 'keyed') == [(1, 'a'), (2, 'B'), (3, 'c')]
    # A rerun changes nothing.
    by_key(pd.DataFrame({'id': [2, 3, 2], 'v': ['old', 'c', 'B']}), 'UPDATE')
    assert rows(ch, 'keyed') == [(1, 'a'), (2, 'B'), (3, 'c')]

    by_key(pd.DataFrame({'id': [1, 4], 'v': ['x', 'd']}), 'IGNORE')
    assert rows(ch, 'keyed') == [(1, 'a'), (2, 'B'), (3, 'c'), (4, 'd')]

    # A table made without a key (MergeTree) is written by key too.
    mage_clickhouse.export(pd.DataFrame({'id': [1], 'v': ['a']}), 'plain', if_exists='replace',
                           verbose=False)
    by_key(pd.DataFrame({'id': [1, 2], 'v': ['A', 'b']}), 'UPDATE', table='plain')
    assert rows(ch, 'plain') == [(1, 'A'), (2, 'b')]

    with pytest.raises(ValueError, match='cannot be null'):
        by_key(pd.DataFrame({'id': [None], 'v': ['z']}), 'UPDATE')
    with pytest.raises(ValueError, match='needs unique_constraints'):
        mage_clickhouse.export(pd.DataFrame({'id': [1]}), 'keyed',
                               unique_conflict_method='UPDATE', verbose=False)
    left = ch.query("SELECT count() FROM system.tables WHERE database = currentDatabase() "
                    "AND name LIKE '%__mage_upsert_%'").result_rows[0][0]
    assert left == 0
