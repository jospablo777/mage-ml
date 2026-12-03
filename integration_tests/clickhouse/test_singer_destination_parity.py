"""
The Rust ClickHouse Singer destination (`mage-service singer destination clickhouse`,
ADR-0050) against the Python one it replaces: the same lines into two tables, compared by
their columns, keys, rows and state. Odd values and names, every date form both read,
keys, an existing table, a schema that changes, many records, failures; a server that
restarts while the destination writes.
"""
import json
import os
import subprocess
import sys
import threading
import time

import pytest

from integration_tests.clickhouse.test_integrations import DESTINATION
from integration_tests.exported_services import stream_service_binary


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


def write(program, clickhouse_settings, database, table, lines, tmp_path, env=None):
    folder = tmp_path / f'{program}_{table}'
    folder.mkdir(parents=True, exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    if state_path.exists():
        state_path.unlink()
    config = dict(sqlalchemy_url=url(clickhouse_settings, database), table_name=table)
    result = subprocess.run(command(program, config, input_path, state_path),
                            capture_output=True, text=True, timeout=600,
                            env=dict(os.environ, **(env or {})))
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def both(clickhouse_settings, database, lines, tmp_path, table='t'):
    return (write('python', clickhouse_settings, database, f'py_{table}', lines, tmp_path),
            write('rust', clickhouse_settings, database, f'rs_{table}', lines, tmp_path))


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


def rows(ch, table):
    names = [n for n, _ in shape(ch, table)[0]]
    listed = ', '.join(f'toString(`{n}`)' for n in names)
    return sorted(ch.query(f'SELECT {listed} FROM `{table}`').result_rows,
                  key=lambda r: tuple('' if v is None else v for v in r))


def assert_same(ch, python, rust, table='t', count=None):
    (py_code, py_state, py_out), (rs_code, rs_state, rs_out) = python, rust
    assert py_code == 0, py_out[-3000:]
    assert rs_code == 0, rs_out[-3000:]
    assert shape(ch, f'rs_{table}') == shape(ch, f'py_{table}')
    py_rows, rs_rows = rows(ch, f'py_{table}'), rows(ch, f'rs_{table}')
    assert rs_rows == py_rows
    if count is not None:
        assert len(py_rows) == count
    assert json.loads(rs_state) == json.loads(py_state)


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
    assert_same(ch, *both(clickhouse_settings, clickhouse_database, lines, tmp_path),
                count=4 + len(DATES))


@pytest.mark.parametrize('keys', [[], ['b', 'id'], ['id']])
def test_keys(clickhouse_settings, clickhouse_database, ch, tmp_path, keys):
    properties = {'id': {'type': ['null', 'integer']}, 'b': {'type': ['string']}}
    lines = [schema_line('s', properties, key_properties=keys)]
    lines += [record('s', id=i if i % 7 else None, b=f'b{i % 3}') for i in range(50)]
    table = 'k' + str(len(keys))
    assert_same(ch, *both(clickhouse_settings, clickhouse_database, lines, tmp_path, table),
                table=table, count=50)


def test_a_schema_that_changes_and_many_records(clickhouse_settings, clickhouse_database, ch,
                                                tmp_path):
    first = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}
    second = dict(first, added={'type': ['null', 'number']})
    lines = [schema_line('s', first, key_properties=['id'])]
    lines += [record('s', id=i, v=f'v{i}') for i in range(25000)]
    lines.append(schema_line('s', second, key_properties=['id']))
    lines += [record('s', id=25000 + i, v=None, added=i / 7) for i in range(15000)]
    lines.append(json.dumps(dict(type='STATE', value={'bookmarks': {'s': {'id': 39999}}})))
    assert_same(ch, *both(clickhouse_settings, clickhouse_database, lines, tmp_path),
                count=40000)


def test_an_existing_table(clickhouse_settings, clickhouse_database, ch, tmp_path):
    for table in ('py_e', 'rs_e'):
        ch.command(f'CREATE TABLE {table} (id Int64, old Nullable(String)) '
                   'ENGINE = MergeTree ORDER BY id')
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'new': {'type': ['boolean']}},
                         key_properties=['id']),
             record('s', id=1, new=True), record('s', id=2, new=False)]
    assert_same(ch, *both(clickhouse_settings, clickhouse_database, lines, tmp_path, 'e'),
                table='e', count=2)


def test_failures_fail_both(clickhouse_settings, clickhouse_database, ch, tmp_path):
    properties = {'id': {'type': ['integer']}}
    cases = {
        'record_before_schema': [record('s', id=1)],
        'clashing_names': [schema_line('s', {'a b': {}, 'A_B': {}})],
        'not_a_date': [schema_line('s', {'at': {'type': ['string'], 'format': 'date-time'}}),
                       record('s', at='2024-02-30')],
        'text_into_an_integer': [schema_line('s', properties), record('s', id='abc')],
    }
    for table in ('py_typed', 'rs_typed'):
        ch.command(f'CREATE TABLE {table} (id String) ENGINE = MergeTree ORDER BY tuple()')
    cases['typed'] = [schema_line('s', properties), record('s', id=1)]
    for name, lines in cases.items():
        python, rust = both(clickhouse_settings, clickhouse_database, lines,
                            tmp_path / name, table=name)
        assert python[0] != 0, f'{name}: Python wrote'
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'
        assert 'tried again' not in rust[2], name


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


def restart_soon(container):
    def restart():
        time.sleep(1.5)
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


def test_the_python_destination_fails_on_the_same_restart(restartable_clickhouse, tmp_path):
    container, settings = restartable_clickhouse
    # Python takes about 4 s for these rows: the restart lands in the middle.
    restarter = restart_soon(container)
    try:
        python = write('python', settings, 'test', 'broken', rows(400000), tmp_path)
    finally:
        restarter.join()
    assert python[0] != 0
