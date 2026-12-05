"""
The MySQL Singer destination (`mage-service singer destination mysql`, ADR-0050) against
what MageML's Python destination wrote for the same lines (recorded in
singer_expected/mysql.json while it existed): the table's columns, keys and rows, and the
state. The every-type dataset, upserts, an existing table, odd names and values, a catalog,
truncation, failures; parallel writers, a killed writer and a lost connection, where
Python left part of a batch or failed.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from integration_tests.mysql.test_integrations import (
    DESTINATION,
    connection_config,
    discover,
    select,
    sync,
)
from integration_tests.mysql.test_singer_source_parity import singer_binary
from integration_tests.singer_expected import compact, expected

INTERNAL = ('_mage_created_at', '_mage_updated_at')


@pytest.fixture(autouse=True, params=['load_data', 'insert'])
def write_path(request, monkeypatch, my):
    """Every test through both ways the Rust destination writes: LOAD DATA LOCAL INFILE
    (the server set to allow it) and multi-row INSERT."""
    if request.param == 'load_data':
        with my.cursor() as cursor:
            cursor.execute('SET GLOBAL local_infile = 1')
        monkeypatch.delenv('MAGE_SINGER_MYSQL_LOAD_DATA', raising=False)
    else:
        monkeypatch.setenv('MAGE_SINGER_MYSQL_LOAD_DATA', 'off')
    return request.param


def command(program, config, input_path, state_path=None, catalog=None, flags=()):
    arguments = ['--config_json', json.dumps(config), '--input_file_path', str(input_path),
                 *flags]
    if state_path is not None:
        arguments += ['--state', str(state_path)]
    if catalog is not None:
        arguments += ['--catalog_json', json.dumps(catalog)]
    if program == 'python':
        return [sys.executable, str(DESTINATION), *arguments]
    return [str(singer_binary()), 'singer', 'destination', 'mysql', '--log_to_stdout', '1',
            *arguments]


def write(program, mysql_settings, database, table, lines, tmp_path, catalog=None,
          flags=(), **extra):
    """Runs one destination on the lines; returns (exit code, state text, output)."""
    folder = tmp_path / f'{program}_{table}'
    folder.mkdir(parents=True, exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    if state_path.exists():
        state_path.unlink()
    config = connection_config(mysql_settings, database, table=table, **extra)
    result = subprocess.run(
        command(program, config, input_path, state_path, catalog, flags),
        capture_output=True, text=True, timeout=600)
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def check(key, my, mysql_settings, database, lines, tmp_path, rows=None, **options):
    """Writes the lines into rs_<table>; its table and state are what the Python
    destination wrote into py_<table> for them (the same through both write paths)."""
    table = options.pop('table', 'dst')

    def python():
        result = write('python', mysql_settings, database, f'py_{table}', lines, tmp_path,
                       **options)
        return contents(my, database, f'py_{table}', result)

    want = expected('mysql', key, python)
    rust = write('rust', mysql_settings, database, f'rs_{table}', lines, tmp_path, **options)
    got = contents(my, database, f'rs_{table}', rust)
    assert got == want
    if rows is not None:
        assert got['count'] == rows


def columns(my, database, table):
    with my.cursor() as cursor:
        cursor.execute(
            'SELECT column_name, column_type, is_nullable, column_key '
            'FROM information_schema.columns WHERE table_schema = %s AND table_name = %s '
            'ORDER BY ordinal_position', (database, table))
        return cursor.fetchall()


def indexes(my, database, table):
    """Each index's uniqueness and columns (not its name, which has the table's)."""
    with my.cursor() as cursor:
        cursor.execute(
            'SELECT non_unique, GROUP_CONCAT(column_name ORDER BY seq_in_index) '
            'FROM information_schema.statistics WHERE table_schema = %s AND table_name = %s '
            'GROUP BY index_name, non_unique ORDER BY 1, 2', (database, table))
        return cursor.fetchall()


def contents(my, database, table, result):
    """A run's table (columns, indexes, rows without the write times) and state. Columns
    are in name order: a discovered catalog lists them in an order that varies."""
    code, state_text, output = result
    assert code == 0, output[-3000:]
    found = sorted(c[0] for c in columns(my, database, table) if c[0] not in INTERNAL)
    rows = []
    if found:
        with my.cursor() as cursor:
            cursor.execute(f'SELECT {", ".join(f"`{n}`" for n in found)} FROM `{table}`')
            rows = sorted([repr(v) for v in row] for row in cursor.fetchall())
    return json.loads(json.dumps(dict(
        columns=sorted(columns(my, database, table)),
        indexes=indexes(my, database, table),
        rows=compact(rows), count=len(rows),
        state=json.loads(state_text) if state_text else None,
    ), default=str))


def schema_line(stream, properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream=stream, schema=dict(properties=properties),
                           replication_method=extra.pop('replication_method', 'FULL_TABLE'),
                           **extra))


def record(stream, **values):
    return json.dumps(dict(type='RECORD', stream=stream, record=values))


def state(stream, **bookmark):
    return json.dumps(dict(type='STATE', value=dict(bookmarks={stream: bookmark})))


def test_the_every_type_dataset(mysql_settings, my, mysql_source, mysql_database, tmp_path):
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    lines = [json.dumps(m) for m in sync(config, select(catalog, tmp_path))]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM src')
        rows = cursor.fetchone()[0]
    check('types_dataset', my, mysql_settings, mysql_database, lines, tmp_path, rows=rows)


UPSERT_PROPERTIES = {
    'id': {'type': ['integer']}, 'name': {'type': ['null', 'string']},
    'n': {'type': ['null', 'number']},
}


@pytest.mark.parametrize('method', ['UPDATE', 'IGNORE'])
def test_upserts_by_key(mysql_settings, my, mysql_database, tmp_path, method):
    head = schema_line('s', UPSERT_PROPERTIES, key_properties=['id'],
                       unique_constraints=['id'], unique_conflict_method=method)
    first = [head] + [record('s', id=i, name=f'n{i}', n=i / 3) for i in range(1, 2500)] + [
        record('s', id=5, name='again in the same batch'), state('s', id=2499),
    ]
    check(f'upserts_{method}_first', my, mysql_settings, mysql_database, first, tmp_path,
          rows=2499)
    # Into rows that are there now, over small batches.
    second = [head] + [record('s', id=i, name=f'second {i}') for i in range(2400, 2600)] + [
        state('s', id=2599)]
    check(f'upserts_{method}_second', my, mysql_settings, mysql_database, second, tmp_path,
          rows=2599, maximum_batch_size_mb=0.002)


@pytest.mark.parametrize('case', ['repeats', 'collation', 'nulls'])
def test_upserts_into_a_table_with_rows(mysql_settings, my, mysql_database, tmp_path, case):
    """Into a table with rows, by LOAD DATA into a staging table and one INSERT ... SELECT:
    a key's last record wins, as row by row; keys MySQL's collation takes as one ('a',
    'A') and null keys go as Python's statements send them."""
    properties = {'code': {'type': ['null', 'string']}, 'v': {'type': ['null', 'integer']}}
    # Null keys need a unique column that is not the primary key.
    keys = [] if case == 'nulls' else ['code']
    head = schema_line('s', properties, key_properties=keys, unique_constraints=['code'],
                       unique_conflict_method='UPDATE')
    first = [head] + [record('s', code=f'k{i}', v=i) for i in range(3000)]
    check(f'with_rows_{case}_first', my, mysql_settings, mysql_database, first, tmp_path,
          rows=3000, table=case)
    second = [head] + [record('s', code=f'k{i}', v=-i) for i in range(2900, 3100)]
    second += {
        'repeats': [record('s', code='k5', v=1), record('s', code='k5', v=2),
                    record('s', code='new', v=1), record('s', code='new', v=3)],
        'collation': [record('s', code='K7', v=70), record('s', code='k7', v=71),
                      record('s', code='Z1', v=1), record('s', code='z1', v=2)],
        'nulls': [record('s', code=None, v=1), record('s', code=None, v=2)],
    }[case]
    check(f'with_rows_{case}_second', my, mysql_settings, mysql_database, second,
          tmp_path / 'again', table=case)


def test_a_table_that_exists_with_other_column_types(mysql_settings, my, mysql_database,
                                                       tmp_path):
    for table in ('py_dst', 'rs_dst'):
        with my.cursor() as cursor:
            cursor.execute(
                f'CREATE TABLE `{table}` (id int, name varchar(12), amount decimal(10, 2), '
                '`at` datetime, payload json, flag smallint)')
    properties = {
        'id': {'type': ['integer']}, 'name': {'type': ['null', 'string']},
        'amount': {'type': ['null', 'number']},
        'at': {'type': ['null', 'string'], 'format': 'date-time'},
        'payload': {'type': ['null', 'object']}, 'flag': {'type': ['null', 'integer']},
        'added': {'type': ['null', 'boolean']},
    }
    lines = [schema_line('s', properties)] + [
        record('s', id=1, name='short', amount=1.005, at='2026-03-04T05:06:07+02:00',
               payload={'k': [1, 2]}, flag=3, added=True),
        record('s', id=2, name='x', amount=12345678.125, at='2026-03-04', payload='text',
               flag=-1, added=None),
        record('s', id=3, amount=-0.0, payload=[1, 'two']),
    ]
    check('existing_table', my, mysql_settings, mysql_database, lines, tmp_path, rows=3)


ODD_PROPERTIES = {
    'ID': {'type': ['integer']}, 'Customer Name': {'type': ['null', 'string']},
    'select': {'type': ['null', 'string']}, 'Größe': {'type': ['null', 'number']},
    'payload': {'type': ['null', 'object']},
    'when': {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
    'flag': {'type': ['null', 'boolean']}, 'big': {'type': ['null', 'integer'], 'minimum': 0},
    'n_text': {'type': ['null', 'integer']},
}


def test_names_and_values_python_writes_oddly(mysql_settings, my, mysql_database, tmp_path):
    lines = [schema_line('s', ODD_PROPERTIES)] + [
        record('s', ID=1, **{'Customer Name': "it's \"q\" back\\slash\ttab\nline end\\",
                             'select': 'Zürich 🚀', 'Größe': 1e16},
               payload={'emoji': '🚀', 'n': 1e-7, 'q': "it's"},
               when='2026-01-02T03:04:05.123456Z', flag=True, big=18446744073709551615,
               n_text=' 1_000 '),
        record('s', ID=123456789012, **{'Customer Name': 42, 'Größe': 0.1},
               payload='plain text', flag=False, n_text='-0'),
        record('s', ID=3, **{'Customer Name': {'nested': True}, 'select': ''},
               payload=7, when=None, n_text='True'),
        # Text with a space is not a number to LOAD DATA: the batch goes by INSERT.
        record('s', ID=5, **{'Größe': ' 1.5'}),
        record('s', ID=4, **{'Customer Name': True, 'Größe': -0.0}, payload=None,
               when='2026-03-04 05:06:07.5'),
    ]
    for lower_case in (True, False):
        table = f'names_{lower_case}'.lower()
        check(f'names_{lower_case}', my, mysql_settings, mysql_database, lines, tmp_path,
              rows=5, table=table, lower_case=lower_case)


def test_arrays(mysql_settings, my, mysql_database, tmp_path):
    """Arrays as Python writes them, `{a, b}`; Python lost their backslashes (I-661)."""
    properties = {'id': {'type': ['integer']},
                  'tags': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
                  'docs': {'type': ['null', 'array'], 'items': {'type': ['null', 'object']}},
                  'untyped': {'type': ['null', 'array']}}
    lines = [schema_line('s', properties),
             record('s', id=1, tags=['a', "it's", None, 'back\\slash', 'q"r'],
                    docs=[{'a': [1, 'x']}, None, '{"b": 2}'], untyped=[1.5, True]),
             record('s', id=2, tags="['p', 'q']", docs=[], untyped='(5, 6)'),
             record('s', id=3, tags=None, docs=None, untyped=None)]
    check('arrays', my, mysql_settings, mysql_database, lines, tmp_path, rows=3)
    with my.cursor() as cursor:
        cursor.execute('SELECT tags FROM rs_dst WHERE id = 1')
        assert cursor.fetchone()[0] == "{a, it's, None, back\\slash, q\"r}"


def test_a_catalog_truncation_and_small_batches(mysql_settings, my, mysql_database, tmp_path):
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
    check('catalog_small_batches', my, mysql_settings, mysql_database, lines, tmp_path,
          rows=300, catalog=catalog, maximum_batch_size_mb=0.001)
    check('truncated', my, mysql_settings, mysql_database, [], tmp_path, rows=0,
          flags=('--truncate_table',))


def test_what_python_failed_on_fails(mysql_settings, my, mysql_database, tmp_path):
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
        'value_mysql_refuses': [schema_line('s', properties), record('s', id=10 ** 30)],
        'text_mysql_refuses': [schema_line('s', properties), record('s', id='2.5')],
        'duplicate_key': [schema_line('s', properties, key_properties=['id']),
                          record('s', id=1), record('s', id=1)],
    }
    for name, lines in cases.items():
        rust = write('rust', mysql_settings, mysql_database, f'rs_{name}', lines, tmp_path)
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'
        # A refused value fails at once: no retries.
        assert 'tried again' not in rust[2], name


def test_a_taps_stream_is_upserted_on_its_key(mysql_settings, my, mysql_database, tmp_path):
    """A Singer tap's SCHEMA has no replication_method and no unique_constraints (Python
    refused it): written as INCREMENTAL and upserted on key_properties, so a tap's second run
    from its bookmark (which reads the bookmark's row again) doubles nothing (SINGER_GAPS F1)."""
    head = json.dumps(dict(type='SCHEMA', stream='s', key_properties=['id'], schema=dict(
        properties={'id': {'type': ['integer']}, 'label': {'type': ['null', 'string']}})))
    tap_state = json.dumps(dict(type='STATE', value=dict(bookmarks={'db-s': {'id': 2}})))
    first = [head, record('s', id=1, label='a'), record('s', id=2, label='b'), tap_state]
    code, state, output = write('rust', mysql_settings, mysql_database, 'tap_s', first, tmp_path)
    assert code == 0, output[-2000:]
    assert json.loads(state) == {'bookmarks': {'db-s': {'id': 2}}}
    second = [head, record('s', id=2, label='b again'), record('s', id=3, label='c'), tap_state]
    code, _, output = write('rust', mysql_settings, mysql_database, 'tap_s', second, tmp_path)
    assert code == 0, output[-2000:]
    with my.cursor() as cursor:
        cursor.execute(f'SELECT id, label FROM `{mysql_database}`.`tap_s` ORDER BY id')
        assert [tuple(r) for r in cursor.fetchall()] == [(1, 'a'), (2, 'b again'), (3, 'c')]


def test_a_failed_batch_leaves_nothing_when_the_run_goes_on(mysql_settings, my,
                                                            mysql_database, tmp_path):
    """Stream a fails after its first statement went in; stream b, into the same table,
    must not commit a's rows with its own (MySQL's START TRANSACTION commits an open one)."""
    properties = {'id': {'type': ['integer']}}
    lines = [schema_line('a', properties)] + [record('a', id=i) for i in range(3000)] + [
        record('a', id=10 ** 30), schema_line('b', properties)] + [
        record('b', id=100000 + i) for i in range(10)]
    folder = tmp_path / 'failed'
    folder.mkdir()
    (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
    config = connection_config(mysql_settings, mysql_database, table='shared')
    result = subprocess.run(command('rust', config, folder / 'input.jsonl'),
                            capture_output=True, text=True, timeout=300)
    assert 'Out of range' in result.stdout + result.stderr, result.stdout[-3000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM shared WHERE id < 100000')
        assert cursor.fetchone()[0] == 0, 'part of the failed batch was committed'


def test_destinations_writing_one_new_table_at_once(mysql_settings, my, mysql_database,
                                                    tmp_path):
    """A stream's batches run as parallel blocks: each destination creates the table if it
    is not there; they wait on each other's DDL instead of failing on it."""
    properties = {'id': {'type': ['integer']}, 'part': {'type': ['integer']}}
    processes = []
    for part in range(4):
        lines = [schema_line('s', properties)] + [
            record('s', id=part * 10000 + i, part=part) for i in range(5000)]
        folder = tmp_path / f'part{part}'
        folder.mkdir()
        (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
        config = connection_config(mysql_settings, mysql_database, table='shared')
        processes.append(subprocess.Popen(
            command('rust', config, folder / 'input.jsonl'),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
    for process in processes:
        output, _ = process.communicate(timeout=300)
        assert process.returncode == 0, output[-3000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*), COUNT(DISTINCT id) FROM shared')
        assert cursor.fetchone() == (20000, 20000)


BIG = 200_000


def big_input(tmp_path, name):
    head = schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}},
                       key_properties=['id'], unique_constraints=['id'],
                       unique_conflict_method='UPDATE')
    lines = [head] + [record('s', id=i, v='x' * 200) for i in range(BIG)] + [
        state('s', id=BIG - 1)]
    folder = tmp_path / name
    folder.mkdir()
    path = folder / 'input.jsonl'
    path.write_text('\n'.join(lines) + '\n')
    return folder, path


def inserting(my, table, database):
    """The connections writing `table` of this test's database: tests run in parallel, and
    another one's table may have the same name."""
    with my.cursor() as cursor:
        cursor.execute(
            "SELECT id FROM information_schema.processlist WHERE command = 'Query' "
            'AND (info LIKE %s OR info LIKE %s) AND db = %s AND id <> CONNECTION_ID()',
            (f'INSERT%`{table}`%', f'LOAD DATA%`{table}`%', database))
        return [row[0] for row in cursor.fetchall()]


def test_a_killed_destination_leaves_no_part_of_its_batch(mysql_settings, my, mysql_database,
                                                           tmp_path):
    """SIGKILL while a batch is being written: its transaction never commits, the state is
    not written, and the batch written again lands once."""
    folder, path = big_input(tmp_path, 'killed')
    state_path = folder / 'state.json'
    # One batch, so the kill always lands inside it.
    config = connection_config(mysql_settings, mysql_database, table='killed',
                               maximum_batch_size_mb=1000)
    cmd = command('rust', config, path, state_path)
    process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline and not inserting(my, 'killed', mysql_database):
        time.sleep(0.005)
    process.send_signal(signal.SIGKILL)
    process.wait()
    assert process.returncode == -signal.SIGKILL, 'it finished before the kill'
    time.sleep(0.5)
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM killed')
        assert cursor.fetchone()[0] == 0, 'part of a batch was committed'
    assert not state_path.exists(), 'the state moved on without its rows'
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout[-3000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*), COUNT(DISTINCT id) FROM killed')
        assert cursor.fetchone() == (BIG, BIG)


def kill_inserts(mysql_settings, table, database, stop, killed, times):
    import mysql.connector

    watcher = mysql.connector.connect(**mysql_settings)
    watcher.autocommit = True
    try:
        while not stop.is_set() and killed[0] < times:
            with watcher.cursor() as cursor:
                cursor.execute(
                    "SELECT id FROM information_schema.processlist WHERE command = 'Query' "
                    'AND (info LIKE %s OR info LIKE %s) AND db = %s '
                    'AND id <> CONNECTION_ID()',
                    (f'INSERT%{table}%', f'LOAD DATA%{table}%', database))
                for (pid,) in cursor.fetchall():
                    try:
                        cursor.execute(f'KILL CONNECTION {int(pid)}')
                        killed[0] += 1
                    except mysql.connector.Error:
                        pass
            time.sleep(0.005)
    finally:
        watcher.close()


def run_with_kills(cmd, mysql_settings, table, database, times):
    env = dict(os.environ, MAGE_SINGER_RETRY_SECONDS='0.2', MAGE_SINGER_RETRIES='5')
    stop, killed = threading.Event(), [0]
    watcher = threading.Thread(target=kill_inserts,
                               args=(mysql_settings, table, database, stop, killed, times))
    watcher.start()
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=600, env=env)
    finally:
        stop.set()
        watcher.join()
    return result, killed[0]


def test_the_rust_destination_writes_again_after_a_lost_connection(
    mysql_settings, my, mysql_database, tmp_path,
):
    folder, path = big_input(tmp_path, 'healed')
    state_path = folder / 'state.json'
    config = connection_config(mysql_settings, mysql_database, table='healed')
    result, killed = run_with_kills(command('rust', config, path, state_path),
                                    mysql_settings, 'healed', mysql_database, times=2)
    assert killed == 2, result.stdout[-2000:]
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'tried again in 0.2 s (retry 1 of 5)' in result.stdout
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*), COUNT(DISTINCT id) FROM healed')
        assert cursor.fetchone() == (BIG, BIG)
    assert json.loads(state_path.read_text()) == {'bookmarks': {'s': {'id': BIG - 1}}}
    # The Python destination failed on the first lost connection.


def run_rust(mysql_settings, database, table, lines, tmp_path, timeout=300, **env):
    folder = tmp_path / table
    folder.mkdir()
    (folder / 'input.jsonl').write_text('\n'.join(lines) + '\n')
    config = connection_config(mysql_settings, database, table=table)
    return subprocess.run(command('rust', config, folder / 'input.jsonl'),
                          capture_output=True, text=True, timeout=timeout,
                          env=dict(os.environ, **env))


def test_a_server_that_refuses_load_data(mysql_settings, my, mysql_database, tmp_path):
    """LOAD DATA tried (MAGE_SINGER_MYSQL_LOAD_DATA=on) on a server with local_infile off:
    the server refuses it before asking for the rows, and the batch goes by INSERT. The
    rows' channel stayed on the connection and the destination hung."""
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['string']}})]
    lines += [record('s', id=i, v='x' * 50) for i in range(20000)]
    with my.cursor() as cursor:
        cursor.execute('SET GLOBAL local_infile = 0')
    try:
        result = run_rust(mysql_settings, mysql_database, 'refused', lines, tmp_path,
                          timeout=120, MAGE_SINGER_MYSQL_LOAD_DATA='on')
    finally:
        with my.cursor() as cursor:
            cursor.execute('SET GLOBAL local_infile = 1')
    assert result.returncode == 0, result.stdout[-3000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM refused')
        assert cursor.fetchone()[0] == 20000


def test_wide_rows_under_a_small_max_allowed_packet(mysql_settings, my, mysql_database,
                                                     tmp_path):
    """A chunk of 2,048 rows of 2 KB is 4 MB: sent as one packet it passed the server's
    max_allowed_packet (here 1 MB), which closed the connection on every try."""
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['string']}})]
    lines += [record('s', id=i, v='y' * 2000) for i in range(5000)]
    with my.cursor() as cursor:
        cursor.execute('SELECT @@GLOBAL.max_allowed_packet')
        previous = cursor.fetchone()[0]
        cursor.execute('SET GLOBAL max_allowed_packet = 1048576')
    try:
        result = run_rust(mysql_settings, mysql_database, 'wide', lines, tmp_path)
    finally:
        with my.cursor() as cursor:
            cursor.execute(f'SET GLOBAL max_allowed_packet = {int(previous)}')
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'tried again' not in result.stdout
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*), MIN(LENGTH(v)) FROM wide')
        assert cursor.fetchone() == (5000, 2000)


def test_mysql_connector_arguments_take_effect(my, mysql_settings, mysql_database, tmp_path):
    """conn_kwargs as mysql-connector took them: sql_mode set for the session (a value too
    long is cut, not refused, under a non-strict mode), raise_on_warnings failing the batch
    such a cut warns of, and failover reaching the next server when one does not answer."""
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE rs_cut (id BIGINT PRIMARY KEY, label VARCHAR(3))')
    lines = [json.dumps(dict(type='SCHEMA', stream='s', key_properties=['id'],
                             replication_method='FULL_TABLE',
                             schema={'properties': {'id': {'type': ['integer']},
                                                    'label': {'type': ['null', 'string']}}})),
             json.dumps(dict(type='RECORD', stream='s', record={'id': 1, 'label': 'abcdef'}))]

    def run(table, **kwargs):
        return write('rust', mysql_settings, mysql_database, table, lines, tmp_path / table,
                     conn_kwargs=kwargs)

    # The server's strict mode refuses the value.
    code, _, output = run('rs_cut')
    assert code != 0 and 'too long' in output.lower(), output[-2000:]
    # A session without it cuts the value, as MySQL does.
    code, _, output = run('rs_cut', sql_mode='')
    assert code == 0, output[-2000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT label FROM rs_cut')
        assert cursor.fetchall() == [('abc',)]
        cursor.execute('DELETE FROM rs_cut')
    # raise_on_warnings: the cut warns, and the batch fails with MySQL's warning.
    code, _, output = run('rs_cut', sql_mode='', raise_on_warnings=True)
    assert code != 0 and 'raise_on_warnings' in output and '1265' in output, output[-2000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM rs_cut')
        assert cursor.fetchall() == [(0,)]
    # failover: the first server does not answer, the next one does.
    import socket

    with socket.socket() as unused:
        unused.bind(('127.0.0.1', 0))
        dead = unused.getsockname()[1]
    config = dict(port=dead, conn_kwargs=dict(failover=[
        dict(host=mysql_settings['host'], port=int(mysql_settings['port']))]))
    good = [lines[0], json.dumps(dict(type='RECORD', stream='s', record={'id': 2, 'label': 'ok'}))]
    folder = tmp_path / 'failover'
    folder.mkdir()
    (folder / 'input.jsonl').write_text('\n'.join(good) + '\n')
    base = connection_config(mysql_settings, mysql_database, table='rs_cut')
    base.update(config)
    result = subprocess.run(command('rust', base, folder / 'input.jsonl'),
                            capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, (result.stdout + result.stderr)[-2000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT id, label FROM rs_cut')
        assert cursor.fetchall() == [(2, 'ok')]


def test_singer_decimals_keep_their_digits(mysql_settings, my, mysql_database, tmp_path,
                                           write_path):
    """`format: singer.decimal` strings go into a DECIMAL(65,30) column with every digit;
    Python made them text, and DOUBLE would round them (SINGER_GAPS F2)."""
    head = schema_line('s', {'id': {'type': ['integer']},
                             'v': {'type': ['null', 'string'], 'format': 'singer.decimal'}})
    values = ['0.1', '-12345678901234567890.123456789012345678', None]
    lines = [head] + [record('s', id=i, v=v) for i, v in enumerate(values)]
    code, _, output = write('rust', mysql_settings, mysql_database, 'decimals', lines,
                            tmp_path)
    assert code == 0, output[-2000:]
    with my.cursor() as cursor:
        cursor.execute(f'SELECT COLUMN_TYPE FROM information_schema.columns WHERE '
                       f"table_schema = '{mysql_database}' AND table_name = 'decimals' "
                       "AND column_name = 'v'")
        assert cursor.fetchone()[0] == 'decimal(65,30)'
        cursor.execute(f'SELECT CAST(v AS CHAR) FROM `{mysql_database}`.decimals ORDER BY id')
        assert [r[0] for r in cursor.fetchall()] == [
            '0.100000000000000000000000000000',
            '-12345678901234567890.123456789012345678000000000000', None]
