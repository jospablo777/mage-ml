"""
The ClickHouse destination through a network cut (integration_tests/network_cut.py): every
connection to its HTTP interface reset for a second in the middle of the inserts. It
finishes with every row once (a ReplacingMergeTree by the key, read with FINAL). The source
through a cut reads every row once: its output is an uninterrupted read's.
"""
import json
import subprocess

import pytest

from integration_tests.network_cut import proxied, run_through_cut
from integration_tests.postgres.test_integrations import singer_binary

ROWS = 200_000


def lines(path):
    out = [dict(type='SCHEMA', stream='orders', key_properties=['id'],
                schema=dict(properties=dict(id=dict(type=['integer']),
                                            v=dict(type=['null', 'string']))))]
    out += [dict(type='RECORD', stream='orders', record=dict(id=i, v='x' * 100))
            for i in range(ROWS)]
    out.append(dict(type='STATE', value=dict(bookmarks=dict(orders=dict(id=ROWS - 1)))))
    path.write_text('\n'.join(json.dumps(line) for line in out) + '\n')
    return path


def test_the_destination_writes_every_row_once_through_a_cut(
        toxiproxy_url, clickhouse_settings, clickhouse_database, ch, tmp_path):
    s = clickhouse_settings
    with proxied(toxiproxy_url, 'clickhouse:8123') as (proxy, host, port):
        config = dict(sqlalchemy_url=(f"clickhouse+http://{s['username']}:{s['password']}@"
                                      f'{host}:{port}/{clickhouse_database}'),
                      table_name='orders')
        state = tmp_path / 'state.json'
        command = [singer_binary(), 'singer', 'destination', 'clickhouse', '--log_to_stdout',
                   '1', '--config_json', json.dumps(config),
                   '--input_file_path', lines(tmp_path / 'in.jsonl'), '--state', state]
        # At the first batch the sink writes ("Draining"), not 0.3 s after the start: the
        # destination takes about a second to start, so the cut fell before any insert, and a
        # run that failed at once read as "the write ended before the cut".
        result, during = run_through_cut(command, toxiproxy_url, proxy, after=0,
                                         when='Draining')
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    assert during, 'no batch was written: ' + result.stdout[-2000:]
    count, distinct = ch.query('SELECT count(), uniqExact(id) FROM orders').result_rows[0]
    assert (count, distinct) == (ROWS, ROWS)
    assert json.loads(state.read_text()) == {'bookmarks': {'orders': {'id': ROWS - 1}}}


@pytest.mark.parametrize('made_before', [False, True])
def test_a_batch_whose_answer_was_lost_is_written_once(
        made_before, toxiproxy_url, clickhouse_settings, clickhouse_database, ch, tmp_path):
    """The server inserted the batch but its answer never came back: the destination sent
    it again and a MergeTree kept both copies (I-869). Each insert carries a deduplication
    token now, and a table made before (without a deduplication window) gets one."""
    if made_before:
        ch.command('CREATE TABLE orders (id Int64, v Nullable(String)) ENGINE = MergeTree '
                   'ORDER BY id')
    s = clickhouse_settings
    with proxied(toxiproxy_url, 'clickhouse:8123') as (proxy, host, port):
        config = dict(sqlalchemy_url=(f"clickhouse+http://{s['username']}:{s['password']}@"
                                      f'{host}:{port}/{clickhouse_database}'),
                      table_name='orders')
        state = tmp_path / 'state.json'
        command = [singer_binary(), 'singer', 'destination', 'clickhouse', '--log_to_stdout',
                   '1', '--config_json', json.dumps(config),
                   '--input_file_path', lines(tmp_path / 'in.jsonl'), '--state', state]
        # From just after the first batch is handed to ClickHouse: its answer is lost.
        result, during = run_through_cut(command, toxiproxy_url, proxy, after=0.05,
                                         lasting=3.0, kind='lost_answers', when='Draining')
    assert during
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    count, distinct = ch.query('SELECT count(), uniqExact(id) FROM orders').result_rows[0]
    assert (count, distinct) == (ROWS, ROWS)


def test_the_source_reads_every_row_once_through_a_cut(
        toxiproxy_url, clickhouse_settings, clickhouse_database, ch, tmp_path):
    ch.command('CREATE TABLE big (id UInt64, v String) ENGINE = MergeTree ORDER BY id')
    ch.command(f"INSERT INTO big SELECT number, repeat('y', 200) FROM numbers({ROWS})")
    s = clickhouse_settings

    def config(host, port):
        return dict(host=host, port=str(port), username=s['username'],
                    password=s['password'], database=clickhouse_database)

    def source(settings, *arguments):
        return [str(singer_binary()), 'singer', 'source', 'clickhouse', '--config_json',
                json.dumps(settings), *arguments]

    direct = config(s['host'], s['port'])
    found = subprocess.run(source(direct, '--discover', '--selected_streams_json', '["big"]'),
                           capture_output=True, text=True, timeout=300)
    assert found.returncode == 0, found.stderr[-2000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):])
    for stream in catalog['streams']:
        for entry in stream['metadata']:
            entry['metadata']['selected'] = True
    catalog_path = tmp_path / 'catalog.json'
    catalog_path.write_text(json.dumps(catalog))
    whole = tmp_path / 'whole.jsonl'
    subprocess.run(source(direct, '--catalog', str(catalog_path), '--output_file_path',
                          str(whole)), check=True, capture_output=True, timeout=600)
    # Answers held to 3 MB a second: the read lasts several seconds, past the cut.
    with proxied(toxiproxy_url, 'clickhouse:8123', rate_kb=3000) as (proxy, host, port):
        healed = tmp_path / 'healed.jsonl'
        result, during = run_through_cut(
            source(config(host, port), '--catalog', str(catalog_path), '--output_file_path',
                   str(healed), '--log_to_stdout', '1'),
            toxiproxy_url, proxy, after=1.0)
    assert during, 'the read ended before the cut: read more rows'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    assert 'failed after' in result.stdout and '(retry 1 of' in result.stdout, \
        'no retry: the cut missed the read'

    def records(path):
        # The records alone: each run has its own extraction times.
        return [json.loads(line)['record'] for line in path.read_text().splitlines()
                if '"RECORD"' in line]

    assert records(healed) == records(whole)
