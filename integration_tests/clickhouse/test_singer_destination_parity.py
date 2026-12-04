"""
The ClickHouse Singer destination (`mage-service singer destination clickhouse`, ADR-0050)
against what MageML's Python program wrote for the same lines (recorded in
singer_expected/clickhouse.json while it existed): each table's columns, keys and rows,
and the state. Odd values and names, every date form, keys, an existing table, a schema
that changes, many records, record metadata, failures; a server that restarts while the
destination writes.
"""
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from integration_tests.exported_services import stream_service_binary
from integration_tests.singer_expected import compact, expected

DESTINATION = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
               / 'destinations' / 'clickhouse' / '__init__.py')


def url(clickhouse_settings, database):
    s = clickhouse_settings
    return (f"clickhouse+http://{s['username']}:{s['password']}@{s['host']}:{s['port']}/"
            f'{database}')


def command(program, config, input_path, state_path):
    arguments = ['--config_json', json.dumps(config), '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        return [sys.executable, '-W', 'ignore', str(DESTINATION), *arguments]
    return [str(stream_service_binary()), 'singer', 'destination', 'clickhouse',
            '--log_to_stdout', '1', *arguments]


def write(program, clickhouse_settings, database, table, lines, tmp_path, env=None, **extra):
    folder = tmp_path / f'{program}_{table}'
    folder.mkdir(parents=True, exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    if state_path.exists():
        state_path.unlink()
    config = dict(dict(sqlalchemy_url=url(clickhouse_settings, database), table_name=table),
                  **extra)
    result = subprocess.run(command(program, config, input_path, state_path),
                            capture_output=True, text=True, timeout=600,
                            env=dict(os.environ, **(env or {})))
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def shape(ch, table):
    columns = ch.query(
        'SELECT name, type FROM system.columns WHERE database = currentDatabase() '
        'AND table = {table:String} ORDER BY position', parameters=dict(table=table),
    ).result_rows
    keys = ch.query(
        'SELECT sorting_key, primary_key FROM system.tables WHERE database = '
        'currentDatabase() AND name = {table:String}', parameters=dict(table=table),
    ).result_rows
    return columns, keys


def table_rows(ch, table, names=None):
    names = names or [n for n, _ in shape(ch, table)[0]]
    listed = ', '.join(f'toString(`{n}`)' for n in names)
    return sorted(ch.query(f'SELECT {listed} FROM `{table}`').result_rows,
                  key=lambda r: tuple('' if v is None else v for v in r))


def contents(ch, result, table):
    """A run's table (columns, keys, rows) and state, as JSON reads them back."""
    code, state, output = result
    assert code == 0, output[-3000:]
    columns, keys = shape(ch, table)
    return json.loads(json.dumps(dict(
        columns=columns, keys=keys, rows=compact(table_rows(ch, table)),
        state=json.loads(state) if state else None)))


def check(ch, clickhouse_settings, database, key, lines, tmp_path, table='t', count=None):
    """The engine's table and state, as the Python program wrote them for these lines."""
    def python():
        result = write('python', clickhouse_settings, database, f'py_{table}', lines,
                       tmp_path)
        return contents(ch, result, f'py_{table}')

    want = expected('clickhouse', key, python)
    rust = write('rust', clickhouse_settings, database, f'rs_{table}', lines, tmp_path)
    got = contents(ch, rust, f'rs_{table}')
    assert got == want
    if count is not None:
        rows = got['rows']
        assert (rows['count'] if isinstance(rows, dict) else len(rows)) == count


def schema_line(stream, properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream=stream, schema=dict(properties=properties),
                           **extra))


def record(stream, **values):
    return json.dumps(dict(type='RECORD', stream=stream, record=values))


ODD = {
    'ID': {'type': ['integer']}, 'Customer Name': {'type': ['null', 'string']},
    'price': {'type': ['null', 'number']}, 'flag': {'type': ['null', 'boolean']},
    'at': {'type': ['null', 'string'], 'format': 'date-time'},
    'day': {'type': ['null', 'string'], 'format': 'date'},
    'opens': {'type': ['null', 'string'], 'format': 'time'},
    'when': {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
    'payload': {'type': ['null', 'object']}, 'tags': {'type': ['null', 'array']},
    'mixed': {'type': ['string', 'integer']}, 'select': {'type': ['null', 'string']},
}

DATES = ['2024-02-29', '2024-02-29T12:34:56', '2024-02-29 12:34:56.5', '2024-02-29T12:34:56Z',
         '2024-02-29T12:34:56.789+02:00', '2024-02-29T23:30:00-05:30', '2024-05', '2024',
         '20240229', '2024/02/29 01:02:03', '02/29/2024', '29/02/2024', '10:30',
         '1969-12-31T23:59:59.999999Z', '2024-02-29T12:34:56.1234567', ' 2024-02-29 ']


def test_odd_values_names_and_dates(clickhouse_settings, clickhouse_database, ch, tmp_path):
    lines = [schema_line('shop-My Orders', ODD, key_properties=['ID'])]
    lines += [
        record('shop-My Orders', ID=1, **{'Customer Name': "it's \"q\" \\ \t\n\b\f\r end\\"},
               price=1e16, flag=True, at=DATES[0], day='2024-02-29', opens='10:30:00',
               when='2024-02-29T01:02:03Z', payload={'a': [1, 'é'], 'b': None},
               tags=['x', 1, None], mixed='7', select='Zürich 🚀',
               _sdc_extracted_at='2024', extra='not in the schema'),
        record('shop-My Orders', ID=2, price=-0.0, flag=False, payload='text', tags='[1]',
               mixed=5),
        record('shop-My Orders', ID=3, price=0.1, payload=7, at=None, when=None,
               **{'Customer Name': ''}),
        record('shop-My Orders', ID=4, price=float('nan')),
    ]
    lines += [record('shop-My Orders', ID=10 + i, at=d, day=d if ':' not in d else None)
              for i, d in enumerate(DATES)]
    lines.append(json.dumps(dict(type='STATE', value={'bookmarks': {'s': {'ID': 26}}})))
    check(ch, clickhouse_settings, clickhouse_database, 'odd', lines, tmp_path,
          count=4 + len(DATES))


@pytest.mark.parametrize('keys', [[], ['b', 'id'], ['id']])
def test_keys(clickhouse_settings, clickhouse_database, ch, tmp_path, keys):
    properties = {'id': {'type': ['null', 'integer']}, 'b': {'type': ['string']}}
    lines = [schema_line('s', properties, key_properties=keys)]
    lines += [record('s', id=i if i % 7 else None, b=f'b{i % 3}') for i in range(50)]
    table = 'k' + str(len(keys))
    check(ch, clickhouse_settings, clickhouse_database, f'keys_{"_".join(keys)}', lines,
          tmp_path, table=table, count=50)


def test_a_schema_that_changes_and_many_records(clickhouse_settings, clickhouse_database, ch,
                                                tmp_path):
    first = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}
    second = dict(first, added={'type': ['null', 'number']})
    lines = [schema_line('s', first, key_properties=['id'])]
    lines += [record('s', id=i, v=f'v{i}') for i in range(25000)]
    lines.append(schema_line('s', second, key_properties=['id']))
    lines += [record('s', id=25000 + i, v=None, added=i / 7) for i in range(15000)]
    lines.append(json.dumps(dict(type='STATE', value={'bookmarks': {'s': {'id': 39999}}})))
    check(ch, clickhouse_settings, clickhouse_database, 'schema_change', lines, tmp_path,
          count=40000)


def test_an_existing_table(clickhouse_settings, clickhouse_database, ch, tmp_path):
    for table in ('py_e', 'rs_e'):
        ch.command(f'CREATE TABLE {table} (id Int64, old Nullable(String)) '
                   'ENGINE = MergeTree ORDER BY id')
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'new': {'type': ['boolean']}},
                         key_properties=['id']),
             record('s', id=1, new=True), record('s', id=2, new=False)]
    check(ch, clickhouse_settings, clickhouse_database, 'existing_table', lines, tmp_path,
          table='e', count=2)


def test_what_python_failed_on_fails(clickhouse_settings, clickhouse_database, ch, tmp_path):
    """Each case failed the Python program too (checked while it existed)."""
    properties = {'id': {'type': ['integer']}}
    cases = {
        'record_before_schema': [record('s', id=1)],
        'clashing_names': [schema_line('s', {'a b': {}, 'A_B': {}})],
        'not_a_date': [schema_line('s', {'at': {'type': ['string'], 'format': 'date-time'}}),
                       record('s', at='2024-02-30')],
        'text_into_an_integer': [schema_line('s', properties), record('s', id='abc')],
    }
    ch.command('CREATE TABLE rs_typed (id String) ENGINE = MergeTree ORDER BY tuple()')
    cases['typed'] = [schema_line('s', properties), record('s', id=1)]
    for name, lines in cases.items():
        rust = write('rust', clickhouse_settings, clickhouse_database, f'rs_{name}', lines,
                     tmp_path / name)
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'
        assert 'tried again' not in rust[2], name


def test_a_native_url_writes_over_the_servers_http_interface(clickhouse_settings,
                                                            clickhouse_database, ch, tmp_path):
    """
    A clickhouse+native:// URL (the Python program wrote over the native protocol): written
    over the same server's HTTP interface, its native-only options logged, any other option
    a ClickHouse setting, an option the HTTP driver ignored logged and left out.
    """
    s = clickhouse_settings
    native = (f"clickhouse+native://{s['username']}:{s['password']}@{s['host']}:9000/"
              f"{clickhouse_database}?compression=lz4&send_receive_timeout=30"
              f"&max_insert_threads=2&http_port={s['port']}")
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'name': {'type': ['string']}},
                         key_properties=['id']),
             record('s', id=1, name='a'), record('s', id=2, name='b')]
    code, _, output = write('rust', clickhouse_settings, clickhouse_database, 'rs_native',
                            lines, tmp_path, sqlalchemy_url=native)
    assert code == 0, output[-3000:]
    assert table_rows(ch, 'rs_native', ['id', 'name']) == [('1', 'a'), ('2', 'b')]
    assert 'HTTP interface, port' in output
    assert 'compression is clickhouse-driver' in output
    # A setting ClickHouse does not have is ClickHouse's error, named.
    code, _, output = write('rust', clickhouse_settings, clickhouse_database, 'rs_native2',
                            lines, tmp_path / 'bad',
                            sqlalchemy_url=native.replace('max_insert_threads', 'no_such_x'))
    assert code != 0 and 'no_such_x' in output, output[-2000:]
    http = url(clickhouse_settings, clickhouse_database) + '?secure=true&verify=true'
    code, _, output = write('rust', clickhouse_settings, clickhouse_database, 'rs_http_opts',
                            lines, tmp_path / 'http', sqlalchemy_url=http)
    assert code == 0, output[-3000:]
    assert 'option secure is not one' in output
    assert table_rows(ch, 'rs_http_opts', ['id']) == [('1',), ('2',)]


# Written at the run's time: checked for a value, not compared.
RUN_TIMES = ('_sdc_received_at', '_sdc_batched_at', '_sdc_sequence')


def test_record_metadata(clickhouse_settings, clickhouse_database, ch, tmp_path):
    """add_record_metadata: the six _sdc_ columns with the messages' extraction times,
    versions and deletion times. Python added the columns in a set's order, which changed
    from run to run: compared by name."""
    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']},
                  '_sdc_deleted_at': {'type': ['null', 'string']}}
    lines = [schema_line('s', properties, key_properties=['id'])]
    lines += [json.dumps(dict(type='RECORD', stream='s', record=dict(id=1, v='a'),
                              time_extracted='2026-03-01T10:00:00.5Z', version=3)),
              json.dumps(dict(type='RECORD', stream='s', record=dict(
                  id=2, v=None, _sdc_deleted_at='2026-03-02T00:00:00+02:00',
                  _sdc_sequence=99))),
              record('s', id=3, v='c', _sdc_table_version='x')]

    def run(program):
        table = f'{program[:2]}_meta'
        result = write(program, clickhouse_settings, clickhouse_database, table, lines,
                       tmp_path, add_record_metadata=True)
        assert result[0] == 0, result[2][-3000:]
        columns, keys = shape(ch, table)
        stable = [n for n, _ in columns if n not in RUN_TIMES]
        for name in RUN_TIMES:
            assert ch.query(f'SELECT countIf(`{name}` IS NULL) FROM {table}').result_rows == [
                (0,)], name
        return json.loads(json.dumps(dict(columns=sorted(columns), keys=keys,
                                          rows=table_rows(ch, table, sorted(stable)))))

    want = expected('clickhouse', 'record_metadata', lambda: run('python'))
    assert run('rust') == want


def versioned(version, ids, activate=True):
    """A full table sync of a versioned stream (as the MongoDB source sends it)."""
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}},
                         key_properties=['id'])]
    lines += [json.dumps(dict(type='RECORD', stream='s', version=version,
                              record=dict(id=i, v=f'v{version}'))) for i in ids]
    if activate:
        lines.append(json.dumps(dict(type='ACTIVATE_VERSION', stream='s', version=version)))
    return lines


def sync(settings, database, table, lines, tmp_path, **extra):
    result = write('rust', settings, database, table, lines, tmp_path / uuid.uuid4().hex,
                   **extra)
    assert result[0] == 0, result[2][-3000:]
    return result


def test_activate_version_keeps_only_the_last_full_sync(clickhouse_settings,
                                                        clickhouse_database, ch, tmp_path):
    """The engine writes the records it holds before activating, and each record carries
    its version: a run of several batches keeps every batch (Python deleted all but the
    last, I-699), the next run's activation removes the older rows."""
    first = [json.dumps(dict(type='ACTIVATE_VERSION', stream='s', version=1))]
    lines = versioned(1, range(210000))
    sync(clickhouse_settings, clickhouse_database, 'av', lines[:1] + first + lines[1:],
         tmp_path)
    assert ch.query('SELECT count(), min(_sdc_table_version), max(_sdc_table_version) '
                    'FROM av').result_rows == [(210000, 1, 1)]
    sync(clickhouse_settings, clickhouse_database, 'av', versioned(2, range(5)), tmp_path)
    assert ch.query('SELECT id, v, _sdc_table_version FROM av ORDER BY id').result_rows == [
        (i, 'v2', 2) for i in range(5)]
    assert shape(ch, 'av')[0] == [('id', 'Int64'), ('v', 'Nullable(String)'),
                                  ('_sdc_table_version', 'Nullable(Int64)')]


def test_activate_version_without_hard_delete_marks_older_rows(clickhouse_settings,
                                                               clickhouse_database, ch,
                                                               tmp_path):
    """hard_delete: false sets _sdc_deleted_at on the older rows (Python's UPDATE failed:
    ClickHouse's lightweight updates need a table setting)."""
    for version, ids in ((1, range(3)), (2, range(1, 3))):
        sync(clickhouse_settings, clickhouse_database, 'soft', versioned(version, ids),
             tmp_path, hard_delete=False)
    rows = ch.query('SELECT id, _sdc_table_version, _sdc_deleted_at IS NOT NULL FROM soft '
                    'ORDER BY _sdc_table_version, id').result_rows
    assert rows == [(0, 1, 1), (1, 1, 1), (2, 1, 1), (1, 2, 0), (2, 2, 0)]


def test_a_table_the_python_program_versioned(clickhouse_settings, clickhouse_database, ch,
                                              tmp_path):
    """The Python program added _sdc_table_version as Int32 (0 in every row) at its first
    ACTIVATE_VERSION: the engine writes into it and removes those rows."""
    ch.command('CREATE TABLE py_av (id Int64, v Nullable(String), _sdc_table_version Int32) '
               'ENGINE = MergeTree ORDER BY id')
    ch.command("INSERT INTO py_av VALUES (7, 'old', 0)")
    sync(clickhouse_settings, clickhouse_database, 'py_av', versioned(5, range(2)), tmp_path)
    assert ch.query('SELECT id, v, _sdc_table_version FROM py_av ORDER BY id').result_rows == [
        (0, 'v5', 5), (1, 'v5', 5)]


def test_versions_without_an_activation_are_kept(clickhouse_settings, clickhouse_database,
                                                 ch, tmp_path):
    sync(clickhouse_settings, clickhouse_database, 'noav', versioned(1, range(2), False),
         tmp_path)
    sync(clickhouse_settings, clickhouse_database, 'noav', versioned(2, range(2), False),
         tmp_path)
    assert ch.query('SELECT _sdc_table_version, count() FROM noav GROUP BY 1 '
                    'ORDER BY 1').result_rows == [(1, 2), (2, 2)]


IMAGE = 'clickhouse/clickhouse-server:25.8'


def free_port():
    import socket

    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


@pytest.fixture
def restartable_clickhouse():
    """
    A ClickHouse of the compose image on a free port, to restart: restarting the shared
    one cut the other tests running beside these (and these skipped in CI, which has no
    bench_ch container). Removed after the test.
    """
    import urllib.request

    if subprocess.run(['docker', 'version'], capture_output=True).returncode != 0:
        pytest.skip('Docker is not available')
    for attempt in range(5):
        port = free_port()
        name = f'it-clickhouse-restart-{os.getpid()}-{attempt}'
        started = subprocess.run([
            'docker', 'run', '-d', '--name', name, '-p', f'127.0.0.1:{port}:8123',
            '-e', 'CLICKHOUSE_USER=mage', '-e', 'CLICKHOUSE_PASSWORD=test',
            '-e', 'CLICKHOUSE_DB=test', '-e', 'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1',
            # The container's own storage: a tmpfs is emptied by the restart.
            IMAGE,
        ], capture_output=True, text=True)
        if started.returncode == 0:
            break
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True)
        if 'address already in use' not in started.stderr or attempt == 4:
            raise AssertionError(f'ClickHouse did not start: {started.stderr}')
    settings = dict(host='127.0.0.1', port=port, username='mage', password='test')
    try:
        deadline = time.monotonic() + 120
        while True:
            try:
                urllib.request.urlopen(f'http://127.0.0.1:{port}/ping', timeout=2).read()
                break
            except OSError:
                assert time.monotonic() < deadline, 'ClickHouse did not answer'
                time.sleep(1)
        yield name, settings
    finally:
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True)


def wait_for_rows(settings, table):
    """The table's (count, distinct ids) once the restarted server answers."""
    import clickhouse_connect

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            client = clickhouse_connect.get_client(database='test', **settings)
            count = client.query(f'SELECT count(), uniqExact(id) FROM {table}').result_rows[0]
            client.close()
            return count
        except Exception:
            time.sleep(1)
    raise AssertionError('the restarted server did not answer')


def rows(count):
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['string']}})]
    return lines + [record('s', id=i, v='x' * 50) for i in range(count)]


def restart_soon(container, after=1.5):
    def restart():
        time.sleep(after)
        subprocess.run(['docker', 'restart', '-t', '0', container], capture_output=True)

    thread = threading.Thread(target=restart)
    thread.start()
    return thread


def test_the_rust_destination_writes_through_a_server_restart(restartable_clickhouse, tmp_path):
    container, settings = restartable_clickhouse
    restarter = restart_soon(container)
    try:
        rust = write('rust', settings, 'test', 'healed', rows(400000), tmp_path,
                     env=dict(MAGE_SINGER_RETRY_SECONDS='1', MAGE_SINGER_RETRIES='8'))
    finally:
        restarter.join()
    assert rust[0] == 0, rust[2][-3000:]
    # Every row; one an insert the restart cut may hold twice.
    assert wait_for_rows(settings, 'healed')[1] == 400000


def test_a_table_prepared_while_the_server_restarts(restartable_clickhouse, tmp_path):
    """The server is down as the destination starts and makes the table: that is tried
    again too (it failed the sync, I-706). Stopped first, so the outage always lands on the
    table's preparation (a restart begun beside the start landed on the write under load)."""
    container, settings = restartable_clickhouse
    # Built (or found up to date) before the outage: cargo's check took seconds, and the
    # server was back before the destination began.
    stream_service_binary()
    subprocess.run(['docker', 'stop', '-t', '0', container], capture_output=True, check=True)

    def start_again():
        time.sleep(2)
        subprocess.run(['docker', 'start', container], capture_output=True)

    restarter = threading.Thread(target=start_again)
    restarter.start()
    try:
        rust = write('rust', settings, 'test', 'prepared', rows(1000), tmp_path,
                     env=dict(MAGE_SINGER_RETRY_SECONDS='1', MAGE_SINGER_RETRIES='8'))
    finally:
        restarter.join()
    assert rust[0] == 0, rust[2][-3000:]
    assert 'Preparing the table of stream s failed and is tried again' in rust[2], \
        rust[2][-3000:]
    assert wait_for_rows(settings, 'prepared') == (1000, 1000)
