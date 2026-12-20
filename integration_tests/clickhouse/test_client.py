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
    real_insert = mage_clickhouse.client.insert_df

    def insert_while_reading(*args, **kwargs):
        # While the new rows are written, the table still answers with the old ones.
        seen.append(ch.query('SELECT count() FROM swapped').result_rows[0][0])
        return real_insert(*args, **kwargs)

    with patch.object(mage_clickhouse.client, 'insert_df', side_effect=insert_while_reading):
        mage_clickhouse.export(pd.DataFrame({'id': [7, 8, 9]}), 'swapped',
                               if_exists='replace', verbose=False)
    assert seen == [2]
    assert [r[0] for r in rows(ch, 'swapped')] == [7, 8, 9]

    with patch.object(mage_clickhouse.client, 'insert_df', side_effect=RuntimeError('cut')):
        with pytest.raises(RuntimeError):
            mage_clickhouse.export(pd.DataFrame({'id': [1]}), 'swapped', if_exists='replace',
                                   verbose=False)
    assert [r[0] for r in rows(ch, 'swapped')] == [7, 8, 9]
    left = ch.query("SELECT count() FROM system.tables WHERE database = currentDatabase() "
                    "AND name LIKE 'swapped__mage_replace_%'").result_rows[0][0]
    assert left == 0
