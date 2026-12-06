"""
The MongoDB destination and source through a network cut (integration_tests/network_cut.py):
every connection reset for a second in the middle of the work. The destination finishes
with every document once; the source's output is the same as an uninterrupted read's.
"""
import json
import subprocess

import pytest

from integration_tests.network_cut import proxied, run_through_cut
from integration_tests.postgres.test_integrations import singer_binary

ROWS = 100_000


def destination_input(path):
    lines = [dict(type='SCHEMA', stream='orders', key_properties=['id'],
                  schema=dict(properties=dict(id=dict(type=['integer']),
                                              v=dict(type=['null', 'string']))))]
    lines += [dict(type='RECORD', stream='orders', record=dict(id=i, v='x' * 100))
              for i in range(ROWS)]
    lines.append(dict(type='STATE', value=dict(bookmarks=dict(orders=dict(id=ROWS - 1)))))
    path.write_text('\n'.join(json.dumps(line) for line in lines) + '\n')
    return path


def test_the_destination_writes_every_document_once_through_a_cut(
        toxiproxy_url, mongo, tmp_path):
    with proxied(toxiproxy_url, 'mongodb:27017') as (proxy, host, port):
        config = dict(connection_string=f'mongodb://{host}:{port}/?directConnection=true',
                      db_name=mongo.name)
        state = tmp_path / 'state.json'
        command = [singer_binary(), 'singer', 'destination', 'mongodb', '--log_to_stdout', '1',
                   '--config_json', json.dumps(config),
                   '--input_file_path', destination_input(tmp_path / 'in.jsonl'),
                   '--state', state]
        result, during = run_through_cut(command, toxiproxy_url, proxy)
    assert during, 'the write ended before the cut: write more documents'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    ids = mongo['orders'].distinct('id')
    assert (mongo['orders'].count_documents({}), len(ids)) == (ROWS, ROWS)
    assert json.loads(state.read_text()) == {'bookmarks': {'orders': {'id': ROWS - 1}}}


@pytest.mark.parametrize('method', ['FULL_TABLE', 'INCREMENTAL'])
def test_the_source_reads_every_document_once_through_a_cut(
        method, toxiproxy_url, mongo, tmp_path):
    """A dropped connection failed the whole sync (I-868). The read continues after the last
    document written; incremental reads by a key that ten documents share (`n`), so a
    continued read skips the documents of the last value already written."""
    mongo['events'].insert_many([dict(_id=i, v='y' * 200, n=i // 10) for i in range(ROWS)])
    # About 23 MB of documents at 4 MB a second: the cut falls inside the read.
    with proxied(toxiproxy_url, 'mongodb:27017', rate_kb=4000) as (proxy, host, port):
        config = tmp_path / 'config.json'
        config.write_text(json.dumps(dict(
            host=f'mongodb://{host}:{port}/?directConnection=true', database=mongo.name)))
        found = subprocess.run(
            [str(singer_binary()), 'singer', 'source', 'mongodb', '--config', str(config),
             '--discover'], capture_output=True, text=True, timeout=300)
        assert found.returncode == 0, found.stderr[-2000:]
        catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
        for stream in catalog['streams']:
            for entry in stream['metadata']:
                entry['metadata']['selected'] = True
                if not entry['breadcrumb']:
                    entry['metadata']['replication-method'] = method
                    if method == 'INCREMENTAL':
                        entry['metadata']['replication-key'] = 'n'
        catalog_path = tmp_path / 'catalog.json'
        catalog_path.write_text(json.dumps(catalog))
        output = tmp_path / 'out.jsonl'
        result, during = run_through_cut(
            [singer_binary(), 'singer', 'source', 'mongodb', '--config', config,
             '--catalog', catalog_path, '--output_file_path', output, '--log_to_stdout', '1'],
            toxiproxy_url, proxy)
    assert during, 'the read ended before the cut: read more documents'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    assert 'the read continues in' in result.stdout, result.stdout[-2000:]
    ids = [json.loads(line)['record']['_id'] for line in output.read_text().splitlines()
           if '"RECORD"' in line]
    # Every document once: none lost, none twice.
    assert len(ids) == ROWS
    assert sorted(int(i) for i in ids) == list(range(ROWS))
