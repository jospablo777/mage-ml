"""
What real singer-io taps write, into the engine's MySQL destination (SINGER_GAPS F1); the
recordings and what they hold are in integration_tests/postgres/test_singer_tap_output.py.
MySQL has no NaN: tap-mongodb's is NULL, as tap-postgres writes it.
"""
import json

import pytest

from integration_tests.mysql.test_singer_destination_parity import write
from integration_tests.postgres.test_singer_tap_output import (
    last_bookmarks,
    stream_lines,
)

CASES = [
    ('tap_postgres_first', 'customers', 3),
    ('tap_postgres_first', 'orders', 250),
    ('tap_mysql', 'items', 3),
    ('tap_mongodb', 'events', 3),
]


@pytest.mark.parametrize('recording,stream,count', CASES,
                         ids=[f'{r}-{s}' for r, s, _ in CASES])
def test_a_taps_stream_into_mysql(mysql_settings, my, mysql_database, tmp_path, recording,
                                  stream, count):
    code, state, output = write('rust', mysql_settings, mysql_database, stream,
                                stream_lines(recording, stream), tmp_path)
    assert code == 0, output[-3000:]
    assert json.loads(state) == last_bookmarks(recording)
    with my.cursor() as cursor:
        cursor.execute(f'SELECT count(*) FROM `{mysql_database}`.`{stream}`')
        assert cursor.fetchone()[0] == count


def test_tap_mongodb_nan_is_null_in_mysql(mysql_settings, my, mysql_database, tmp_path):
    code, _, output = write('rust', mysql_settings, mysql_database, 'events',
                            stream_lines('tap_mongodb', 'events'), tmp_path)
    assert code == 0, output[-3000:]
    with my.cursor() as cursor:
        cursor.execute(f'SELECT `_id`, score, tags FROM `{mysql_database}`.`events` '
                       'ORDER BY `_id`')
        got = [(i, s, json.loads(t)) for i, s, t in cursor.fetchall()]
    assert got == [
        ('65f000000000000000000001', 1.5, ['x', 'y']),
        ('65f000000000000000000002', None, []),
        ('65f000000000000000000003', -1e300, [None, 1, 'two']),
    ]


def test_activate_version_removes_what_the_source_no_longer_has(mysql_settings, my,
                                                                mysql_database, tmp_path):
    """tap-postgres' second FULL_TABLE run, under a new version: the row deleted at the source
    goes at its ACTIVATE_VERSION (SINGER_GAPS F3)."""
    for recording in ('tap_postgres_first', 'tap_postgres_second'):
        code, _, output = write('rust', mysql_settings, mysql_database, 'customers',
                                stream_lines(recording, 'customers'), tmp_path / recording)
        assert code == 0, output[-3000:]
    assert '1 rows of other versions removed' in output
    with my.cursor() as cursor:
        cursor.execute(f'SELECT id FROM `{mysql_database}`.`customers` ORDER BY id')
        assert [r[0] for r in cursor.fetchall()] == [1, 3]
