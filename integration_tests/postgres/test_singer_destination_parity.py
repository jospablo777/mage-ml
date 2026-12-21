"""
The PostgreSQL Singer destination (`mage-service singer destination postgresql`, ADR-0050)
against what MageML's Python destination wrote for the same Singer lines (recorded in
singer_expected/postgresql.json while it existed): the table's columns, their types and
order, constraints, every row (without the write times), the state written, and the exit
code. Odd input on purpose: the 32-type dataset, upserts and deletes, a table that exists
with other column types, Unicode and reserved column names, arrays as text, values that
need PostgreSQL's casts, a catalog, truncation, small batches.
"""
import json
import os
import subprocess
import sys
import uuid

import pytest

from integration_tests.postgres.test_integrations import (
    DESTINATION,
    discover,
    select,
    singer_binary,
    sync,
)
from integration_tests.singer_expected import (
    compact,
    expected,
    without_intended_differences,
)

INTERNAL = ('_mage_created_at', '_mage_updated_at')


def config_for(postgres_settings, schema, table, **extra):
    return dict(
        database=postgres_settings['dbname'], host=postgres_settings['host'],
        password=postgres_settings['password'], port=int(postgres_settings['port']),
        username=postgres_settings['user'], schema=schema, table=table, **extra,
    )


def write(program, postgres_settings, schema, table, lines, tmp_path, catalog=None,
          flags=(), **extra):
    """Runs one destination on the lines; returns (exit code, state text, output)."""
    folder = tmp_path / f'{program}_{table}'
    folder.mkdir(exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    if state_path.exists():
        state_path.unlink()
    config = json.dumps(config_for(postgres_settings, schema, table, **extra))
    arguments = ['--config_json', config, '--input_file_path', str(input_path),
                 '--state', str(state_path), *flags]
    if catalog is not None:
        arguments += ['--catalog_json', json.dumps(catalog)]
    if program == 'python':
        command = [sys.executable, str(DESTINATION), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'destination', 'postgresql',
                   '--log_to_stdout', '1', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def contents(pg, schema, table, result):
    """A run's table (columns, constraints, rows without the write times) and state.
    Columns are in name order: a discovered catalog lists them in an order that varies from
    run to run."""
    code, state_text, output = result
    assert code == 0, output[-3000:]
    found = sorted(c for c in columns(pg, schema, table) if c[0] not in INTERNAL)
    listed = ', '.join(f'"{n}"::text' for n, _, _, _ in found)
    rows = []
    if found:
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT {listed} FROM "{schema}"."{table}"')
            rows = sorted(cursor.fetchall(), key=lambda r: [(v is None, v) for v in r])
        pg.rollback()
    return json.loads(json.dumps(dict(
        columns=sorted(columns(pg, schema, table)),
        constraints=[c[1] for c in constraints(pg, schema, table)],
        rows=compact(rows), count=len(rows),
        state=json.loads(state_text) if state_text else None,
    )))


def check(key, pg, postgres_settings, schema, lines, tmp_path, rows=None, **options):
    """Writes the lines into rs_<table>; its table and state are what the Python
    destination wrote into py_<table> for them."""
    table = options.pop('table', 'dst')

    def python():
        result = write('python', postgres_settings, schema, f'py_{table}', lines, tmp_path,
                       **options)
        return contents(pg, schema, f'py_{table}', result)

    want = expected('postgresql', key, python)
    rust = write('rust', postgres_settings, schema, f'rs_{table}', lines, tmp_path, **options)
    got = contents(pg, schema, f'rs_{table}', rust)
    assert got == want
    if rows is not None:
        assert got['count'] == rows


def columns(pg, schema, table):
    with pg.cursor() as cursor:
        cursor.execute(
            'SELECT column_name, data_type, udt_name, character_maximum_length '
            'FROM information_schema.columns WHERE table_schema = %s AND table_name = %s '
            'ORDER BY ordinal_position', (schema, table),
        )
        found = cursor.fetchall()
    pg.rollback()
    return found


def constraints(pg, schema, table):
    with pg.cursor() as cursor:
        cursor.execute(
            'SELECT contype, pg_get_constraintdef(oid) FROM pg_constraint '
            'WHERE conrelid = %s::regclass ORDER BY 1, 2', (f'"{schema}"."{table}"',),
        )
        found = cursor.fetchall()
    pg.rollback()
    return found


def schema_line(stream, properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream=stream, schema=dict(properties=properties),
                           replication_method=extra.pop('replication_method', 'FULL_TABLE'),
                           **extra))


def record(stream, **values):
    return json.dumps(dict(type='RECORD', stream=stream, record=values))


def state(stream, **bookmark):
    return json.dumps(dict(type='STATE', value=dict(bookmarks={stream: bookmark})))


def test_the_32_type_dataset(postgres_settings, pg, schema, source_table, source_rows,
                             tmp_path):
    config, catalog = discover(postgres_settings, schema, tmp_path)
    # The recording's catalog had no exact-number format (L-206): its numerics were double
    # precision columns, as here.
    messages = sync(config, select(without_intended_differences(catalog), tmp_path))
    lines = [json.dumps(m) for m in messages]
    check('types_dataset', pg, postgres_settings, schema, lines, tmp_path,
          rows=len(source_rows))


UPSERT_PROPERTIES = {
    'id': {'type': ['integer']}, 'name': {'type': ['null', 'string']},
    'n': {'type': ['null', 'number']},
    '_mage_deleted_at': {'type': ['null', 'string'], 'format': 'date-time'},
}


@pytest.mark.parametrize('method', ['UPDATE', 'IGNORE'])
def test_upserts_and_deletes_by_key(postgres_settings, pg, schema, tmp_path, method):
    head = schema_line('s', UPSERT_PROPERTIES, key_properties=['id'], unique_constraints=['id'],
                       unique_conflict_method=method)
    first = [head] + [record('s', id=i, name=f'n{i}', n=i / 3) for i in range(1, 2500)] + [
        record('s', id=5, name='again in the same batch'),
        record('s', id=7, name=None, _mage_deleted_at='2026-01-01T00:00:00Z'),
        record('s', id=9000, _mage_deleted_at='2026-01-02T00:00:00Z'),
        state('s', id=2499),
    ]
    check(f'upserts_{method}_first', pg, postgres_settings, schema, first, tmp_path)
    # Into rows that are there now: updates, deletes, inserts, over small batches.
    second = [head] + [record('s', id=i, name=f'second {i}') for i in range(2400, 2600)] + [
        record('s', id=3, _mage_deleted_at='2026-02-01T00:00:00Z'), state('s', id=2599),
    ]
    check(f'upserts_{method}_second', pg, postgres_settings, schema, second, tmp_path,
          maximum_batch_size_mb=0.002)


def test_a_table_that_exists_with_other_column_types(postgres_settings, pg, schema,
                                                       tmp_path):
    for table in ('py_dst', 'rs_dst'):
        with pg.cursor() as cursor:
            cursor.execute(
                f'CREATE TABLE "{schema}"."{table}" (id integer, name varchar(12), '
                'amount numeric(10, 2), at timestamp, tags varchar(20)[], payload json, '
                'flag smallint)'
            )
        pg.commit()
    properties = {
        'id': {'type': ['integer']}, 'name': {'type': ['null', 'string']},
        'amount': {'type': ['null', 'number']},
        'at': {'type': ['null', 'string'], 'format': 'date-time'},
        'tags': {'type': ['null', 'array'], 'items': {'type': ['string']}},
        'payload': {'type': ['null', 'object']}, 'flag': {'type': ['null', 'integer']},
        'added': {'type': ['null', 'boolean']},
    }
    lines = [schema_line('s', properties)] + [
        record('s', id=1, name='short', amount=1.005, at='2026-03-04T05:06:07+02:00',
               tags=['a', 'b'], payload={'k': [1, 2]}, flag=3, added=True),
        record('s', id=2, name='x', amount=12345678.125, at='2026-03-04', tags="['c']",
               payload='text', flag=-1, added=None),
        record('s', id=3, amount=-0.0, payload=[1, 'two'], tags=[]),
    ]
    check('existing_table', pg, postgres_settings, schema, lines, tmp_path, rows=3)


def test_names_values_and_arrays_python_writes_oddly(postgres_settings, pg, schema, tmp_path):
    properties = {
        'ID': {'type': ['integer']}, 'Customer Name': {'type': ['null', 'string']},
        'select': {'type': ['null', 'string']}, 'Größe': {'type': ['null', 'number']},
        'payload': {'type': ['null', 'object']},
        'tags': {'type': 'array', 'items': {'type': ['null', 'string']}},
        'docs': {'type': ['null', 'array'], 'items': {'type': ['null', 'object']}},
        'when': {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
        'flag': {'type': ['null', 'boolean']},
    }
    lines = [schema_line('s', properties)] + [
        record('s', ID=1, **{'Customer Name': "it's \"q\" back\\slash\ttab\nline",
                             'select': 'Zürich 🚀', 'Größe': 1e16},
               payload={'emoji': '🚀', 'n': 1e-7}, tags=['a', 'b,c', None, 'q"r'],
               docs=[{'a': 1}, None, '{"b": 2}'], when='2026-01-02T03:04:05.123456Z',
               flag='yes'),
        record('s', ID=123456789012, **{'Customer Name': 42, 'Größe': 0.1},
               payload='plain text', tags='["j", "k"]', docs=[], flag=False),
        record('s', ID=3, **{'Customer Name': {'nested': True}, 'select': ''},
               payload=7, tags="['p', 'q']", when=None),
        record('s', ID=4, **{'Customer Name': True}, tags=[]),
    ]
    for lower_case in (True, False):
        table = f'names_{lower_case}'.lower()
        check(f'names_{lower_case}', pg, postgres_settings, schema, lines, tmp_path,
              table=table, rows=4, lower_case=lower_case)


def test_a_catalog_truncation_and_small_batches(postgres_settings, pg, schema, tmp_path):
    catalog = dict(streams=[dict(
        tap_stream_id='s', schema=dict(properties={
            'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']},
        }), replication_method='INCREMENTAL', key_properties=['id'], unique_constraints=['id'],
        unique_conflict_method='UPDATE',
    )])
    lines = [schema_line('s', {'other': {'type': ['string']}})] + [
        line for i in range(300) for line in (
            [record('s', id=i, v=f'v{i}', extra='dropped')] +
            ([state('s', id=i)] if i % 50 == 49 else []))
    ]
    check('catalog_small_batches', pg, postgres_settings, schema, lines, tmp_path,
          rows=300, catalog=catalog, maximum_batch_size_mb=0.001)
    check('truncated', pg, postgres_settings, schema, [], tmp_path, rows=0,
          flags=('--truncate_table',))


def test_what_python_failed_on_fails(postgres_settings, pg, schema, tmp_path):
    """Each case failed the Python destination too (checked while it existed)."""
    properties = {'id': {'type': ['integer']}}
    cases = {
        'validation': [schema_line('s', properties, disable_column_type_check=False),
                       record('s', id='not an integer')],
        # A SCHEMA without a method is a Singer tap's, written (test_singer_tap_output.py);
        # a method the destination does not know still fails.
        'unknown_replication_method': [json.dumps(dict(type='SCHEMA', stream='s',
                                                       schema=dict(properties=properties),
                                                       replication_method='SOMETIMES')),
                                       record('s', id=1)],
        # An unknown type is skipped as singer-python reads it; a BATCH's rows are in files.
        'batch_message': [schema_line('s', properties),
                          json.dumps(dict(type='BATCH', stream='s', manifest=['file:///x']))],
        'record_before_schema': [record('s', id=1)],
        'value_postgresql_refuses': [schema_line('s', {'id': {'type': ['integer']}}),
                                     record('s', id=10 ** 30)],
    }
    for name, lines in cases.items():
        rust = write('rust', postgres_settings, schema, f'rs_{name}', lines, tmp_path)
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'


def test_destinations_writing_one_new_table_at_once(postgres_settings, pg, schema, tmp_path):
    """A stream's batches run as parallel blocks: each destination creates the table if it
    is not there; they wait on each other's DDL instead of failing on it."""
    properties = {'id': {'type': ['integer']}, 'part': {'type': ['integer']}}
    processes = []
    for part in range(4):
        lines = [schema_line('s', properties)] + [
            record('s', id=part * 10000 + i, part=part) for i in range(5000)
        ]
        folder = tmp_path / f'part{part}'
        folder.mkdir()
        (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
        config = json.dumps(config_for(postgres_settings, schema, 'shared'))
        processes.append(subprocess.Popen(
            [str(singer_binary()), 'singer', 'destination', 'postgresql', '--config_json',
             config, '--input_file_path', str(folder / 'input.jsonl'), '--log_to_stdout', '1'],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        ))
    for process in processes:
        output, _ = process.communicate(timeout=300)
        assert process.returncode == 0, output[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT id) FROM "{schema}"."shared"')
        assert cursor.fetchone() == (20000, 20000)
    pg.rollback()


def test_a_killed_destination_leaves_no_part_of_its_batch(postgres_settings, pg, schema,
                                                           tmp_path):
    """SIGKILL while a batch is being written: its transaction never commits, the state is
    not written, and the batch written again lands once (upserts by key)."""
    import signal
    import time

    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}
    head = schema_line('s', properties, key_properties=['id'], unique_constraints=['id'],
                       unique_conflict_method='UPDATE')
    lines = [head] + [record('s', id=i, v='x' * 200) for i in range(400000)] + [
        state('s', id=399999)]
    folder = tmp_path / 'killed'
    folder.mkdir()
    (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    # One batch, so the kill always lands inside it.
    config = json.dumps(config_for(postgres_settings, schema, 'killed',
                                   maximum_batch_size_mb=1000))
    command = [str(singer_binary()), 'singer', 'destination', 'postgresql', '--config_json',
               config, '--input_file_path', str(folder / 'input.jsonl'), '--state',
               str(state_path), '--log_to_stdout', '1']
    # Its own application name: tests run in parallel, and the kill must find this COPY.
    application = f'singer-killed-{uuid.uuid4().hex[:8]}'
    env = dict(os.environ, PGAPPNAME=application)
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               env=env)
    # Killed while its COPY runs: the rows are on their way, none committed.
    deadline = time.monotonic() + 300
    copying = False
    while time.monotonic() < deadline and not copying:
        with pg.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s "
                "AND state = 'active' AND query LIKE 'COPY%%'", (application,),
            )
            copying = cursor.fetchone()[0] > 0
        pg.rollback()
        time.sleep(0.01)
    assert copying, 'the COPY never started'
    process.send_signal(signal.SIGKILL)
    process.wait()
    assert process.returncode == -signal.SIGKILL, 'it finished before the kill'
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*) FROM "{schema}"."killed"')
        assert cursor.fetchone()[0] == 0, 'part of a batch was committed'
    pg.rollback()
    assert not state_path.exists(), 'the state moved on without its rows'
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT id) FROM "{schema}"."killed"')
        assert cursor.fetchone() == (400000, 400000)
    pg.rollback()
    assert json.loads(state_path.read_text()) == {'bookmarks': {'s': {'id': 399999}}}


def test_singer_decimals_keep_their_digits(postgres_settings, pg, schema, tmp_path):
    """`format: singer.decimal` strings (singer-python, singer-sdk, MageML's Google Ads and
    Sheets sources) go into a NUMERIC column with every digit; Python made them text, and a
    number column would round them (SINGER_GAPS F2)."""
    head = schema_line('s', {'id': {'type': ['integer']},
                             'v': {'type': ['null', 'string'], 'format': 'singer.decimal'}})
    values = ['0.1', '-12345678901234567890.123456789012345678', '1E+3', None]
    lines = [head] + [record('s', id=i, v=v) for i, v in enumerate(values)] + [
        record('s', id=9, v=7)]
    code, _, output = write('rust', postgres_settings, schema, 'decimals', lines, tmp_path)
    assert code == 0, output[-2000:]
    assert columns(pg, schema, 'decimals')[1][:2] == ('v', 'numeric')
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT v::text FROM "{schema}".decimals ORDER BY id')
        assert [r[0] for r in cursor.fetchall()] == [
            '0.1', '-12345678901234567890.123456789012345678', '1000', None, '7']
    pg.rollback()
