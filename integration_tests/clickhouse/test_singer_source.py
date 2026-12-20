"""
The engine's ClickHouse Singer source (CH-G2): ClickHouse was a destination and a change
capture mirror, never a source. Against ClickHouse 25.8: discovery, a FULL_TABLE sync, an
INCREMENTAL sync that continues after its bookmark, values kept exact (UInt64, decimals with
their scale, times in UTC, arrays), and a table read whole in bounded memory.
"""
import json
import subprocess
import sys

import pytest

from integration_tests.exported_services import stream_service_binary


@pytest.fixture
def config(clickhouse_settings, clickhouse_database):
    s = clickhouse_settings
    return dict(host=s['host'], port=str(s['port']), username=s['username'],
                password=s['password'], database=clickhouse_database)


def run(config, *arguments, state=None):
    command = [str(stream_service_binary()), 'singer', 'source', 'clickhouse',
               '--config_json', json.dumps(config), *arguments]
    if state is not None:
        command += ['--state_json', json.dumps(state)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    return result.stdout


def lines(output, kind):
    found = []
    for line in output.splitlines():
        if line.startswith('{'):
            message = json.loads(line, parse_float=str, parse_int=str)
            if message.get('type') == kind:
                found.append(message)
    return found


def catalog(config, tmp_path, method, key=None):
    discovered = json.loads(run(config, '--discover', '--selected_streams_json', '["orders"]'))
    stream = discovered['streams'][0]
    stream['replication_method'] = method
    for entry in stream['metadata']:
        entry['metadata']['selected'] = True
        if entry['breadcrumb'] == []:
            entry['metadata']['replication-method'] = method
            if key:
                entry['metadata']['replication-key'] = key
    if key:
        stream['replication_key'] = key
    path = tmp_path / f'catalog_{method}.json'
    path.write_text(json.dumps(discovered))
    return stream, path


@pytest.fixture
def orders(ch):
    ch.command(
        "CREATE TABLE orders (id UInt64, amount Decimal(18, 2), at DateTime64(6, "
        "'America/Chicago'), name Nullable(String), tags Array(String), big UInt64) "
        'ENGINE = MergeTree ORDER BY id'
    )
    ch.command(
        "INSERT INTO orders VALUES (1, 1.10, '2026-12-20 10:00:00.123456', 'a', ['x', 'y'], "
        "18446744073709551615), (2, 2.50, '2026-12-20 11:00:00', NULL, [], 5)"
    )


def test_discovery_names_types_and_the_key(config, orders, tmp_path):
    stream, _ = catalog(config, tmp_path, 'FULL_TABLE')
    properties = stream['schema']['properties']
    assert stream['key_properties'] == ['id']
    # A UInt64 can pass Int64's range: an exact whole number, which PostgreSQL holds as
    # NUMERIC where its BIGINT could not.
    assert properties['id']['type'] == ['number'] and properties['id']['format'] == 'decimal'
    assert properties['id']['multipleOf'] == 1
    assert properties['amount']['type'] == ['number'] and properties['amount']['multipleOf'] == 0.01
    assert properties['at']['format'] == 'date-time'
    assert properties['name']['type'] == ['null', 'string']
    # An array is no integer column, whatever its element type.
    assert properties['tags']['type'] == ['object']


def test_a_full_table_sync_keeps_every_value(config, orders, tmp_path):
    _, path = catalog(config, tmp_path, 'FULL_TABLE')
    records = [m['record'] for m in lines(run(config, '--catalog', str(path)), 'RECORD')]
    assert records == [
        {'id': '1', 'amount': '1.10', 'at': '2026-12-20T16:00:00.123456+00:00', 'name': 'a',
         'tags': ['x', 'y'], 'big': '18446744073709551615'},
        {'id': '2', 'amount': '2.50', 'at': '2026-12-20T17:00:00.000000+00:00', 'name': None,
         'tags': [], 'big': '5'},
    ]


def test_an_incremental_sync_continues_after_its_bookmark(config, orders, tmp_path):
    _, path = catalog(config, tmp_path, 'INCREMENTAL', key='at')
    output = run(config, '--catalog', str(path))
    states = lines(output, 'STATE')
    bookmark = states[-1]['value']['bookmarks']['orders']['at']
    assert bookmark == '2026-12-20T17:00:00.000000+00:00'
    assert len(lines(output, 'RECORD')) == 2

    later = run(config, '--catalog', str(path),
                state={'bookmarks': {'orders': {'at': '2026-12-20T16:30:00+00:00'}}})
    assert [m['record']['id'] for m in lines(later, 'RECORD')] == ['2']


def test_log_based_is_refused_with_the_methods_clickhouse_takes(config, orders, tmp_path):
    _, path = catalog(config, tmp_path, 'LOG_BASED')
    command = [str(stream_service_binary()), 'singer', 'source', 'clickhouse',
               '--config_json', json.dumps(config), '--catalog', str(path)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    assert result.returncode != 0
    assert 'no change log' in result.stdout + result.stderr


# Runs the engine and prints its records' count and its peak memory in MB.
PEAK = """
import resource, subprocess, sys
done = subprocess.run(sys.argv[1:], capture_output=True, text=True)
records = done.stdout.count('"type": "RECORD"')
peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
mb = peak / 1024 / 1024 if sys.platform == 'darwin' else peak / 1024
print(done.returncode, records, int(mb))
sys.stderr.write(done.stderr[-2000:])
"""


def test_a_large_table_streams_in_bounded_memory(config, ch, tmp_path):
    ch.command('CREATE TABLE orders (id UInt64, payload String) ENGINE = MergeTree ORDER BY id')
    ch.command("INSERT INTO orders SELECT number, repeat('x', 200) FROM numbers(300000)")
    _, path = catalog(config, tmp_path, 'FULL_TABLE')
    command = [sys.executable, '-c', PEAK, str(stream_service_binary()), 'singer', 'source',
               'clickhouse', '--config_json', json.dumps(config), '--catalog', str(path)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=600)
    code, records, peak_mb = (int(part) for part in result.stdout.split())
    assert code == 0, result.stderr
    assert records == 300000
    # 300,000 rows of 200 bytes are 60 MB of values: read as they arrive, not held.
    assert peak_mb < 60, peak_mb
