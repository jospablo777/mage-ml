"""
The PostgreSQL Singer source (`mage-service singer source postgresql`, ADR-0050) against
what MageML's Python source wrote for the same catalog, state and query (recorded in
singer_expected/postgresql_source.json while it existed): every SCHEMA, RECORD and STATE
line, its keys sorted and its numbers as their text. The 32-type dataset, a table of odd
values, incremental bookmarks, a batch with a filter, a column subset; failures.
"""
import json
import subprocess
import sys

import pytest

from integration_tests.postgres import test_integrations
from integration_tests.postgres.test_integrations import SOURCE, select
from integration_tests.postgres.test_singer_destination_parity import singer_binary
from integration_tests.singer_expected import (
    expected,
    lines_digest,
    without_intended_differences,
)


def discover(postgres_settings, schema, tmp_path):
    """The engine's catalog as the recordings' catalogs were: without the exact-number
    format, which discovery adds on purpose (L-206, test_numeric_digits.py)."""
    config, catalog = test_integrations.discover(postgres_settings, schema, tmp_path)
    return config, without_intended_differences(catalog)

def run(program, config_path, catalog_path, tmp_path, state=None, query=None):
    """The source's data lines (not its logs), its exit code and its output."""
    arguments = ['--config', str(config_path), '--catalog', str(catalog_path)]
    if state is not None:
        arguments += ['--state_json', json.dumps(state)]
    if query is not None:
        arguments += ['--query_json', json.dumps(query)]
    if program == 'python':
        command = [sys.executable, str(SOURCE), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'source', 'postgresql', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    lines = [
        line for line in result.stdout.splitlines()
        if line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"'))
    ]
    return result.returncode, lines, result.stdout[-3000:] + result.stderr[-3000:]


def check(key, config_path, catalog_path, tmp_path, rows=None, engine_differs=None,
          **options):
    """The engine's lines, as the Python source wrote them (but for `engine_differs`, which
    turns the Python lines into the engine's where it differs on purpose); the engine's
    lines."""
    def lines(program):
        code, found, output = run(program, config_path, catalog_path, tmp_path, **options)
        assert code == 0, output
        return dict(lines=lines_digest(found),
                    records=sum(1 for line in found if '"RECORD"' in line[:20]))

    want = expected('postgresql_source', key, lambda: lines('python'))
    if engine_differs:
        want = dict(want, lines=engine_differs(want['lines']))
    got = lines('rust')
    assert got == want
    if rows is not None:
        assert got['records'] == rows
    return got


def test_the_32_type_dataset(postgres_settings, schema, source_table, source_rows, tmp_path):
    config, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path)
    check('types_dataset', config, catalog_path, tmp_path, rows=len(source_rows))


ODD_TABLE = """
CREATE TYPE {schema}.mood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE {schema}.odd (
    id integer PRIMARY KEY, f4 real, f8 double precision, n numeric, n2 numeric(12, 2),
    t text, c char(5), vc varchar(20), b boolean, d date, ts timestamp, tstz timestamptz,
    tm time, tmtz timetz, iv interval, ba bytea, u uuid, j json, jb jsonb, m money,
    ip inet, mood {schema}.mood, ints integer[], texts text[], nums numeric[],
    dates date[], jbs jsonb[], bigs bigint[], bools boolean[]
);
INSERT INTO {schema}.odd VALUES
 (1, 'NaN', 'Infinity', 'NaN', 1.50, '', 'ab', 'x', true, 'infinity', 'infinity',
  '-infinity', '24:00:00', '03:04:05.5+05:30', '1 year 2 mons 3 days 04:05:06.5',
  '\\x00ff5c', '0f8fad5b-d9cb-469f-a165-70867728950e', '"text"', '{"a": 1.10, "z": [1e2]}',
  '$1,234.50', '192.168.0.1/24', 'happy', '{1,NULL,3}', '{"a b","c,d",NULL,"q\\"r",""}',
  '{1.50,NaN}', '{2026-01-01,2026-12-31}', ARRAY['{"k": 1}'::jsonb, NULL],
  '{9223372036854775807}', '{t,f}'),
 (2, -0.0, 1e-320, -0.000, NULL, E'tab\\there\\nline \\\\ "q" ''s Zürich 🚀', NULL, NULL,
  false, '0001-01-01', '2026-01-02 03:04:05.000001', '2026-01-02 03:04:05.123+00',
  '00:00:00.000001', '24:00:00+00', '-1 days +02:00:00', '\\x', NULL, 'null',
  '{"emoji": "🚀", "ctl": "\\u0001"}', '-$0.01', '::1', 'sad', '{}', '{}', '{}', '{}',
  '{}', '{}', '{}'),
 (3, 3.4028235e+38, -1.7976931348623157e308, 123456789012345678901234567890.123456789,
  -99999.99, NULL, 'abcde', 'Größe', NULL, '2026-02-28', NULL, NULL, NULL, NULL,
  '-178 years -3 mons', NULL, NULL, '[1, 2.50, null]', '123456789012345678901234567890',
  NULL, NULL, NULL, '{{1,2},{3,4}}', '{"{braces}","back\\\\slash"}', NULL, NULL, NULL,
  NULL, NULL);
"""


def test_a_table_of_odd_values(postgres_settings, pg, schema, tmp_path):
    with pg.cursor() as cursor:
        cursor.execute(ODD_TABLE.replace('{schema}', schema))
    pg.commit()
    config, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='odd')
    def end_of_day(lines):
        """psycopg2 read 24:00:00 as 00:00:00, the day's start; the engine keeps it
        (I-802)."""
        out = []
        for line in lines:
            if '"id": "#number:1"' in line:
                line = line.replace('"tm": "00:00:00"', '"tm": "24:00:00"')
            if '"id": "#number:2"' in line:
                line = line.replace('"tmtz": "00:00:00+00:00"', '"tmtz": "24:00:00+00:00"')
            out.append(line)
        assert out != lines, 'the recording has no 24:00:00 to turn'
        return out

    check('odd', config, catalog_path, tmp_path, rows=3, engine_differs=end_of_day)


@pytest.fixture
def events(pg, schema):
    with pg.cursor() as cursor:
        cursor.execute(
            f'CREATE TABLE {schema}.events (id bigint PRIMARY KEY, name text, '
            'updated_at timestamptz)'
        )
        cursor.execute(
            f"INSERT INTO {schema}.events SELECT n, 'row ' || n, "
            "timestamptz '2026-01-01' + n * interval '1 minute' FROM generate_series(1, 5000) n"
        )
    pg.commit()


def test_incremental_bookmarks_batches_and_filters(postgres_settings, pg, schema, events,
                                                    tmp_path):
    config, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='events',
                          replication_method='INCREMENTAL', replication_key='updated_at')
    # From a bookmark: a STATE line follows each record.
    bookmark = {'bookmarks': {'events': {'updated_at': '2026-01-03T00:00:00+00:00'}}}
    check('from_bookmark', config, catalog_path, tmp_path, state=bookmark)
    # A batch of a run: its rows only.
    check('batch', config, catalog_path, tmp_path, rows=700,
          query={'_offset': 1000, '_limit': 700})
    # A filter on a column, with a quote in its value.
    check('filter_quoted', config, catalog_path, tmp_path, rows=0, query={'name': "row 7'"})
    check('filter', config, catalog_path, tmp_path, rows=1, query={'name': 'row 7'})


def test_a_column_subset(postgres_settings, pg, schema, events, tmp_path):
    config, catalog = discover(postgres_settings, schema, tmp_path)
    for entry in catalog['streams']:
        for metadata in entry['metadata']:
            if metadata['breadcrumb'] == ['properties', 'name']:
                metadata['metadata']['selected'] = False
    path = tmp_path / 'subset.json'
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'events']
    for metadata in catalog['streams'][0]['metadata']:
        if metadata['breadcrumb'] != ['properties', 'name']:
            metadata['metadata']['selected'] = True
    catalog['streams'][0]['replication_method'] = 'FULL_TABLE'
    path.write_text(json.dumps(catalog))
    check('subset', config, path, tmp_path, rows=5000)
    _, lines, _ = run('rust', config, path, tmp_path)
    assert '"name"' not in lines[1]


def test_values_python_could_not_read_fail(postgres_settings, pg, schema, tmp_path):
    """A BC date failed the Python source too (checked while it existed)."""
    with pg.cursor() as cursor:
        cursor.execute(f"CREATE TABLE {schema}.old (id integer, d date)")
        cursor.execute(f"INSERT INTO {schema}.old VALUES (1, '0044-03-15 BC')")
    pg.commit()
    config, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='old')
    rust = run('rust', config, catalog_path, tmp_path)
    assert rust[0] != 0, rust[2]
