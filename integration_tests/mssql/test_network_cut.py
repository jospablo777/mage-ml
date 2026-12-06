"""
The SQL Server destination and source through a network cut (integration_tests/network_cut.py):
every TDS connection reset for a second in the middle of the work. The proxy forwards to the
compose service under test: MAGE_TEST_MSSQL_SERVICE (`mssql`, Babelfish, by default; CI's
SQL Server step sets `sqlserver`). The destination finishes with every row once; the source's
output is the same as an uninterrupted read's.
"""
import json
import os
import subprocess

from integration_tests.mssql.test_singer import execute, rows, run
from integration_tests.network_cut import proxied, run_through_cut
from integration_tests.postgres.test_integrations import singer_binary

ROWS = 100_000
# The server under test, as toxiproxy reaches it in the compose network. Proxying Babelfish
# while the test checked SQL Server, the cuts went to the other server.
UPSTREAM = f"{os.getenv('MAGE_TEST_MSSQL_SERVICE', 'mssql')}:1433"
# Answers held to this many KB a second: a fast server finished before the cut otherwise.
RATE_KB = 3000


def config(mssql_settings, schema, host, port, **extra):
    return dict(host=host, port=port, database=mssql_settings['database'],
                username=mssql_settings['user'], password=mssql_settings['password'],
                schema=schema, encrypt=False, **extra)


def test_the_destination_writes_every_row_once_through_a_cut(
        toxiproxy_url, mssql_settings, mssql_schema, tmp_path):
    schema, connection = mssql_schema
    path = tmp_path / 'in.jsonl'
    lines = [dict(type='SCHEMA', stream='orders', key_properties=['id'],
                  unique_constraints=['id'], unique_conflict_method='UPDATE',
                  schema=dict(properties=dict(id=dict(type=['integer']),
                                              v=dict(type=['null', 'string']))))]
    lines += [dict(type='RECORD', stream='orders', record=dict(id=i, v='x' * 100))
              for i in range(ROWS)]
    lines.append(dict(type='STATE', value=dict(bookmarks=dict(orders=dict(id=ROWS - 1)))))
    path.write_text('\n'.join(json.dumps(line) for line in lines) + '\n')
    with proxied(toxiproxy_url, UPSTREAM, rate_kb=RATE_KB) as (proxy, host, port):
        state = tmp_path / 'state.json'
        command = [singer_binary(), 'singer', 'destination', 'mssql', '--log_to_stdout', '1',
                   '--config_json', json.dumps(config(mssql_settings, schema, host, port,
                                                      table='orders')),
                   '--input_file_path', path, '--state', state]
        result, during = run_through_cut(command, toxiproxy_url, proxy, after=0.5)
    assert during, 'the write ended before the cut: write more rows'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    assert rows(connection, f'SELECT COUNT(*), COUNT(DISTINCT id) FROM {schema}.orders') == [
        (ROWS, ROWS)]
    assert json.loads(state.read_text()) == {'bookmarks': {'orders': {'id': ROWS - 1}}}


def test_the_source_reads_every_row_once_through_a_cut(
        toxiproxy_url, mssql_settings, mssql_schema, tmp_path):
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.big (id BIGINT PRIMARY KEY, v NVARCHAR(300))')
    for start in range(0, ROWS, 1000):
        values = ', '.join(f"({i}, N'{'y' * 200}{i}')" for i in range(start, start + 1000))
        execute(connection, f'INSERT INTO {schema}.big VALUES {values}')
    direct = config(mssql_settings, schema, mssql_settings['host'], mssql_settings['port'])
    found = run('source', direct, ['--discover', '--selected_streams_json', '["big"]'])
    assert found.returncode == 0, found.stderr[-2000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for stream in catalog['streams']:
        for entry in stream['metadata']:
            entry['metadata']['selected'] = True
    catalog_path = tmp_path / 'catalog.json'
    catalog_path.write_text(json.dumps(catalog))
    whole = tmp_path / 'whole.jsonl'
    subprocess.run([str(singer_binary()), 'singer', 'source', 'mssql', '--config_json',
                    json.dumps(direct), '--catalog', str(catalog_path),
                    '--output_file_path', str(whole)], check=True, capture_output=True,
                   timeout=600)
    with proxied(toxiproxy_url, UPSTREAM, rate_kb=RATE_KB) as (proxy, host, port):
        healed = tmp_path / 'healed.jsonl'
        result, during = run_through_cut(
            [singer_binary(), 'singer', 'source', 'mssql', '--config_json',
             json.dumps(config(mssql_settings, schema, host, port)), '--catalog', catalog_path,
             '--output_file_path', healed, '--log_to_stdout', '1'],
            toxiproxy_url, proxy, after=0.3)
    assert during, 'the read ended before the cut: read more rows'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]

    def records(path):
        # The records alone: each run has its own extraction times.
        return [json.loads(line)['record'] for line in path.read_text().splitlines()
                if '"RECORD"' in line]

    assert records(healed) == records(whole)
