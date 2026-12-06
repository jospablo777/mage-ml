"""
What real singer-io taps write, into the engine's PostgreSQL destination (SINGER_GAPS F1):
tap-postgres, tap-mysql and tap-mongodb, recorded by integration_tests/singer_taps/record.py.
Their messages carry what MageML's own sources never write: no replication_method,
bookmarks keyed by tap_stream_id and naming every stream, versions and ACTIVATE_VERSION,
time_extracted, Decimal digits (0.0000, 312.50), each tap's date-time forms (tap-mysql's TIME
as a 1970 date-time), and from tap-mongodb bare NaN, `{}` schemas, `anyOf` with `{}`, a
second SCHEMA mid-stream and fields (the key `_id` too) that no SCHEMA declares.

The Python destination failed on each of them (KeyError on the bookmarks, "Replication
method None not supported", IndexError on `{}`), so the expectations are written here.
Each stream is written as Mage writes it: one stream a run into its table, with the run's
STATE lines.
"""
import json
from pathlib import Path

import pytest

from integration_tests.postgres.test_singer_destination_parity import write

TAPS = Path(__file__).resolve().parents[1] / 'singer_taps'


def stream_lines(recording, stream):
    """The recording's lines for one stream, and every STATE line, as the tap wrote them
    (not parsed and written again, so 0.0000, 1E-34 and NaN stay as they are)."""
    kept = []
    for line in (TAPS / f'{recording}.jsonl').read_text(encoding='utf-8').splitlines():
        kind = line.split('"type": "', 1)[1].split('"', 1)[0]
        if kind == 'STATE' or (kind in ('RECORD', 'SCHEMA', 'ACTIVATE_VERSION')
                               and f'"stream": {json.dumps(stream)}' in line):
            kept.append(line)
    return kept


def last_bookmarks(recording):
    states = [json.loads(line) for line in
              (TAPS / f'{recording}.jsonl').read_text(encoding='utf-8').splitlines()
              if '"type": "STATE"' in line]
    return dict(bookmarks=states[-1]['value']['bookmarks'])


def run(postgres_settings, schema, table, recording, stream, tmp_path):
    code, state, output = write('rust', postgres_settings, schema, table,
                                stream_lines(recording, stream), tmp_path)
    assert code == 0, output[-3000:]
    # The tap's own state, saved once its rows are in.
    assert json.loads(state) == last_bookmarks(recording)
    return output


def rows(pg, schema, table, columns, order):
    listed = ', '.join(f'"{c}"::text' for c in columns)
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT {listed} FROM "{schema}"."{table}" ORDER BY "{order}"')
        found = [dict(zip(columns, row)) for row in cursor.fetchall()]
    pg.rollback()
    return found


def column_types(pg, schema, table):
    with pg.cursor() as cursor:
        cursor.execute(
            'SELECT column_name, data_type FROM information_schema.columns '
            'WHERE table_schema = %s AND table_name = %s', (schema, table))
        found = dict(cursor.fetchall())
    pg.rollback()
    return found


def test_tap_postgres_full_table_and_incremental_streams(postgres_settings, pg, schema,
                                                          tmp_path):
    output = run(postgres_settings, schema, 'customers', 'tap_postgres_first', 'customers',
                 tmp_path)
    assert 'upserted on its key_properties (id)' in output
    got = rows(pg, schema, 'customers',
               ['id', 'big', 'amount', 'score', 'name', 'born', 'wake', 'seen', 'updated_at',
                'profile', 'tags', 'counts'], 'id')
    assert got == [
        dict(id='1', big='9223372036854775807', amount='12345678901234.568', score='1e+300',
             name='Ana', born='1990-01-31 00:00:00+00', wake='23:59:59.999999',
             seen='2024-02-29 12:34:56.789+00', updated_at='2024-02-29 12:34:56.789+00',
             profile='{"n": [1, 2], "tier": "gold"}', tags='{"x","y,z","é"}', counts='{1,2,3}'),
        dict(id='2', big=None, amount='-0.0001', score=None, name='Zoë "quoted"',
             born='0001-01-01 00:00:00+00', wake='00:00:00', seen='1970-01-01 00:00:00+00',
             updated_at='2000-01-01 06:00:00+00', profile='[]', tags='{}', counts='{}'),
        # tap-postgres writes NaN and -Infinity as null.
        dict(id='3', big='1', amount='0', score=None, name='日本語 text',
             born='9999-12-31 00:00:00+00', wake='12:00:00',
             seen='2262-04-11 23:47:16.854775+00', updated_at='2026-12-05 15:30:00+00',
             profile='{"nested": {"deep": true}}', tags='{NULL,"n"}', counts='{NULL,0}'),
    ]

    run(postgres_settings, schema, 'orders', 'tap_postgres_first', 'orders', tmp_path)
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), sum(total), count(note), max(placed_at)::text '
                       f'FROM "{schema}".orders')
        assert cursor.fetchone() == (250, 39218.75, 200, '2026-01-11 10:00:00+00')
    pg.rollback()

    # The second run, from the first's state: the FULL_TABLE stream again, under a new
    # version (row 2 deleted at the source, row 1 renamed), and the incremental one from its
    # bookmark, which tap-postgres reads again (order 250), under the same version. Both are
    # upserted on their keys; the FULL_TABLE stream's ACTIVATE_VERSION removes the row the
    # source no longer has (SINGER_GAPS F3), the incremental one's removes nothing.
    output = run(postgres_settings, schema, 'customers', 'tap_postgres_second', 'customers',
                 tmp_path)
    assert '1 rows of other versions removed' in output
    assert [r['name'] for r in rows(pg, schema, 'customers', ['id', 'name'], 'id')] == [
        'Ana María', '日本語 text']
    output = run(postgres_settings, schema, 'orders', 'tap_postgres_second', 'orders',
                 tmp_path)
    assert '0 rows of other versions removed' in output
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT order_id) FROM "{schema}".orders')
        assert cursor.fetchone() == (260, 260)
    pg.rollback()


def test_tap_mysql_values(postgres_settings, pg, schema, tmp_path):
    run(postgres_settings, schema, 'items', 'tap_mysql', 'items', tmp_path)
    got = rows(pg, schema, 'items', ['id', 'flag', 'bits', 'price', 'wake', 'seen', 'doc'],
               'id')
    # tap-mysql writes TIME as a date-time on 1970-01-01 (838:59:59 is 34 days on).
    assert got == [
        dict(id='1', flag='true', bits='true', price='100000000000000',
             wake='1970-02-04 22:59:59+00', seen='2024-02-29 12:34:56.789012+00',
             doc='{"n": [1, 2], "tier": "gold"}'),
        dict(id='2', flag='false', bits='false', price='-1e-06',
             wake='1969-12-31 11:30:00+00', seen='1000-01-01 00:00:00+00', doc='null'),
        dict(id='3', flag=None, bits=None, price='0', wake='1970-01-01 00:00:00+00',
             seen='9999-12-31 00:00:00+00', doc='{"nested": {"deep": true}}'),
    ]


def test_tap_mongodb_fields_no_schema_declares(postgres_settings, pg, schema, tmp_path):
    output = run(postgres_settings, schema, 'events', 'tap_mongodb', 'events', tmp_path)
    assert 'columns _id, name, n, big, active, mixed added from its records' in output
    types = column_types(pg, schema, 'events')
    assert {k: types[k] for k in ('_id', 'name', 'n', 'big', 'active', 'tags', 'doc', 'price',
                                  'at')} == dict(
        _id='text', name='text', n='bigint', big='bigint', active='boolean', tags='jsonb',
        doc='jsonb', price='double precision', at='timestamp with time zone')
    got = rows(pg, schema, 'events', ['_id', 'name', 'n', 'score', 'tags', 'doc', 'mixed'], '_id')
    assert got == [
        dict(_id='65f000000000000000000001', name='Ana', n='1', score='1.5',
             tags='["x", "y"]', doc='{"n": [1, 2], "tier": "gold"}', mixed=None),
        # The bare NaN tap-mongodb writes.
        dict(_id='65f000000000000000000002', name='Zoë "quoted"', n=None, score='NaN',
             tags='[]', doc='{}', mixed=None),
        dict(_id='65f000000000000000000003', name='日本語', n='-5', score='-1e+300',
             tags='[null, 1, "two"]', doc='{"nested": {"deep": true}}', mixed='text'),
    ]


@pytest.mark.parametrize('recording', ['tap_postgres_first', 'tap_postgres_second',
                                       'tap_mysql', 'tap_mongodb'])
def test_the_recordings_are_what_the_taps_wrote(recording):
    """The recordings stay raw tap output: a hand edit would test our own idea of a tap."""
    lines = (TAPS / f'{recording}.jsonl').read_text(encoding='utf-8').splitlines()
    kinds = {line.split('"type": "', 1)[1].split('"', 1)[0] for line in lines}
    assert {'SCHEMA', 'RECORD', 'STATE', 'ACTIVATE_VERSION'} <= kinds
    assert all('"time_extracted": ' in line for line in lines if '"type": "RECORD"' in line)


def sdk_batch_lines(stream, folder, expanded):
    """MeltanoLabs' tap-postgres (singer-sdk) in batch mode for one stream: its SCHEMA, its
    BATCH (the recorded files copied into `folder`), the STATE lines; with `expanded`, each
    BATCH as the RECORD lines of its files, as the tap writes without batch mode."""
    import gzip
    import shutil

    source = TAPS / 'sdk_batches'
    for path in source.iterdir():
        shutil.copy(path, folder / path.name)
    kept = []
    for line in (TAPS / 'sdk_tap_postgres_batch.jsonl').read_text().splitlines():
        message = json.loads(line)
        if message['type'] != 'STATE' and message.get('stream') != stream:
            continue
        if message['type'] == 'BATCH':
            line = line.replace('{BATCHES}', str(folder))
            if expanded:
                for uri in json.loads(line)['manifest']:
                    rows = gzip.decompress(Path(uri.removeprefix('file://')).read_bytes())
                    kept += [json.dumps(dict(type='RECORD', stream=stream))[:-1]
                             + f', "record": {row}}}'
                             for row in rows.decode().splitlines() if row]
                continue
        kept.append(line)
    return kept


@pytest.mark.parametrize('stream', ['tap_src-customers', 'tap_src-orders'])
def test_a_singer_sdk_taps_batch_messages_are_its_records(postgres_settings, pg, schema,
                                                         tmp_path, stream):
    """A singer-sdk tap in batch mode sends BATCH messages naming gzip JSON lines files
    (SINGER_GAPS A6; the engine refused them, the Python destination skipped them and lost
    the rows): the table is the one the same records as RECORD lines make."""
    from integration_tests.postgres.test_singer_destination_parity import contents

    results = {}
    for expanded in (False, True):
        folder = tmp_path / f'batches_{expanded}'
        folder.mkdir()
        table = f'{"records" if expanded else "batch"}_{stream.split("-")[1]}'
        lines = sdk_batch_lines(stream, folder, expanded)
        assert any('"BATCH"' in line for line in lines) != expanded
        found = contents(pg, schema, table, write('rust', postgres_settings, schema, table,
                                                  lines, tmp_path))
        results[expanded] = found
    assert results[False] == results[True]
    assert results[False]['count'] == (3 if stream == 'tap_src-customers' else 250)
