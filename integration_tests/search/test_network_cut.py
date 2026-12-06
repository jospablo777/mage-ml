"""
The Elasticsearch and OpenSearch destinations through a network cut
(integration_tests/network_cut.py): every connection reset for a second in the middle of
the bulk requests. Each finishes with every document once (ids from the key).
"""
import json
import uuid

import pytest

from integration_tests.network_cut import proxied, run_through_cut
from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.search.test_singer_destination_parity import call

ROWS = 50_000


@pytest.mark.parametrize('name', ['elasticsearch', 'opensearch'])
def test_the_destination_writes_every_document_once_through_a_cut(
        request, name, toxiproxy_url, tmp_path):
    url = request.getfixturevalue(f'{name}_url').rstrip('/')
    # No '_': the destination writes it as '-' in index names.
    index = f'cut{uuid.uuid4().hex[:8]}'
    path = tmp_path / 'in.jsonl'
    lines = [dict(type='SCHEMA', stream='items', key_properties=['id'],
                  schema=dict(properties=dict(id=dict(type=['integer']),
                                              v=dict(type=['null', 'string']))))]
    lines += [dict(type='RECORD', stream='items', record=dict(id=i, v='x' * 100))
              for i in range(ROWS)]
    lines.append(dict(type='STATE', value=dict(bookmarks=dict(items=dict(id=ROWS - 1)))))
    path.write_text('\n'.join(json.dumps(line) for line in lines) + '\n')
    try:
        with proxied(toxiproxy_url, f'{name}:9200') as (proxy, host, port):
            # Ids from the key: without them the destination does not send a batch again,
            # since the cluster would keep both copies.
            config = dict(scheme='http', host=host, port=port, table=index,
                          metadata_fields=dict(items=dict(_id='$.id')))
            state = tmp_path / 'state.json'
            command = [singer_binary(), 'singer', 'destination', name, '--log_to_stdout', '1',
                       '--config_json', json.dumps(config), '--input_file_path', path,
                       '--state', state]
            result, during = run_through_cut(command, toxiproxy_url, proxy, after=0.3)
        assert during, 'the write ended before the cut: write more documents'
        assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
        call(f'{url}/{index}/_refresh', 'POST')
        assert call(f'{url}/{index}/_count')['count'] == ROWS
        assert json.loads(state.read_text()) == {'bookmarks': {'items': {'id': ROWS - 1}}}
    finally:
        call(f'{url}/{index}', 'DELETE')
