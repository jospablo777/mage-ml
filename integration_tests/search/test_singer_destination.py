"""
The Elasticsearch and OpenSearch Singer destinations on the engine where they differ from
the Python programs on purpose: refused documents with raise_on_error off, fields that are
missing or ambiguous, the index template's dates and helpers, updates, and the
authorization each setting sends.
"""
import base64
import datetime as dt
import http.server
import json
import subprocess
import threading
import uuid

import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.search.test_singer_destination_parity import (
    call,
    record,
    schema,
    settings,
)


@pytest.fixture(params=['elasticsearch', 'opensearch'])
def cluster(request):
    name = request.param
    url = request.getfixturevalue(f'{name}_url')
    table = f'it_{uuid.uuid4().hex[:10]}'
    yield name, url, table
    for index in call(f"{url}/_cat/indices/{table.replace('_', '-')}*?format=json") or []:
        call(f"{url}/{index['index']}", 'DELETE')


def run(cluster, lines, tmp_path, flags=(), **extra):
    name, url, table = cluster
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in lines) + '\n')
    config = settings(url, table, **extra) if url else extra
    return subprocess.run(
        [str(singer_binary()), 'singer', 'destination', name, '--log_to_stdout', '1',
         '--config_json', json.dumps(config), '--input_file_path', str(input_path),
         '--state', str(tmp_path / 'state.json'), *flags],
        capture_output=True, text=True, timeout=300,
    )


def documents(url, index):
    call(f'{url}/{index}/_refresh', 'POST')
    found = call(f'{url}/{index}/_search', 'POST', {'size': 1000})
    return {hit['_id']: hit['_source'] for hit in found['hits']['hits']}


def test_refused_documents_are_warnings_with_raise_on_error_off(cluster, tmp_path):
    """The Python programs failed the run (Elasticsearch's logger had no warning, and
    OpenSearch's did not read bulk_kwargs)."""
    _, url, table = cluster
    lines = [schema('mixed', {'id': {'type': ['integer']},
                              'v': {'type': ['null', 'object', 'string']}}),
             record('mixed', id=1, v={'a': 1}), record('mixed', id=2, v='text'),
             record('mixed', id=3, v={'a': 2})]
    result = run(cluster, lines, tmp_path, bulk_kwargs={'raise_on_error': False})
    assert result.returncode == 0, result.stdout[-3000:]
    warnings = [json.loads(line) for line in result.stdout.splitlines()
                if '"WARNING"' in line and 'refused a document' in line]
    assert len(warnings) == 1
    assert 'records_inserted": 2' in result.stdout
    found = documents(url, table.replace('_', '-'))
    assert sorted(d['id'] for d in found.values()) == [1, 3]


def test_elasticsearch_pys_bulk_arguments_are_read(cluster, tmp_path):
    """bulk_kwargs as the Python program passed them to elasticsearch-py's bulk helpers:
    max_chunk_bytes splits the requests, max_retries with the backoffs sends again what a
    busy cluster refuses, use_parallel sends thread_count chunks at once (SINGER_GAPS B3;
    the engine read only chunk_size and raise_on_error)."""
    _, url, table = cluster
    lines = [schema('many', {'id': {'type': ['integer']}, 'v': {'type': ['string']}})]
    lines += [record('many', id=n, v='x' * 50) for n in range(2000)]
    result = run(cluster, lines, tmp_path, bulk_kwargs={
        'use_parallel': True, 'thread_count': 3, 'queue_size': 4, 'chunk_size': 100,
        'max_chunk_bytes': 5000, 'max_retries': 2, 'initial_backoff': 0.1,
        'max_backoff': 1})
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'is not read by the engine' not in result.stdout
    call(f"{url}/{table.replace('_', '-')}/_refresh", 'POST')
    counted = call(f"{url}/{table.replace('_', '-')}/_count")
    assert counted['count'] == 2000
    # Another argument is named in the log, and the run goes on.
    result = run(cluster, lines[:2], tmp_path, bulk_kwargs={'pipeline': 'p'})
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'bulk_kwargs.pipeline is not read by the engine' in result.stdout


@pytest.mark.parametrize('path, error', [
    ('missing', 'has nothing at missing'),
    ('tags[*]', 'matches 2 values'),
])
def test_index_fields_must_name_one_value(cluster, tmp_path, path, error):
    """The Python programs failed on these too, through a logger call Mage's logger did not
    take."""
    lines = [schema('s', {'id': {'type': ['integer']}, 'tags': {'type': ['array']}}),
             record('s', id=1, tags=['a', 'b'])]
    result = run(cluster, lines, tmp_path, index_format='{{ stream_name }}-{{ x }}',
                 index_schema_fields={'s': {'x': path}})
    assert result.returncode != 0
    assert error in result.stdout + result.stderr


def test_index_names_with_the_templates_dates(cluster, tmp_path):
    """Documented, never provided by the Python programs."""
    _, url, table = cluster
    properties = {'id': {'type': ['integer']},
                  'at': {'type': ['string'], 'format': 'date-time'}}
    lines = [schema('s', properties),
             record('s', id=1, at='2024-03-04T23:30:00-02:00'),
             record('s', id=2, at='2025-12-31T01:00:00Z')]
    template = '{{ stream_name }}-{{ to_monthly(at) }}-{{ current_timestamp_yearly }}'
    result = run(cluster, lines, tmp_path, index_format=template,
                 index_schema_fields={'s': {'at': 'at'}})
    assert result.returncode == 0, result.stdout[-3000:]
    year = dt.datetime.now(dt.timezone.utc).year
    prefix = table.replace('_', '-')
    names = sorted(i['index'] for i in call(f'{url}/_cat/indices/{prefix}*?format=json'))
    # The record's own date, not UTC's: 2024-03-04 at -02:00.
    assert names == [f'{prefix}-2024.03-{year}', f'{prefix}-2025.12-{year}']


# Elasticsearch only: OpenSearch has no _op_type setting (a skip would fail CI's no-skips
# check).
@pytest.mark.parametrize('cluster', ['elasticsearch'], indirect=True)
def test_updates_send_the_record_as_doc(cluster, tmp_path):
    """Elasticsearch's _op_type update: the record's fields update the document (the Python
    program sent the record as a whole document, which the cluster refused)."""
    _, url, table = cluster
    properties = {'guid': {'type': ['string']}, 'a': {'type': ['null', 'integer']},
                  'b': {'type': ['null', 'integer']}}
    keyed = {'s': {'_id': 'guid'}}
    first = [schema('s', properties), record('s', guid='g1', a=1, b=1)]
    assert run(cluster, first, tmp_path, metadata_fields=keyed).returncode == 0
    second = [schema('s', properties), record('s', guid='g1', b=2)]
    result = run(cluster, second, tmp_path, metadata_fields=keyed, _op_type='update')
    assert result.returncode == 0, result.stdout[-3000:]
    assert documents(url, table.replace('_', '-')) == {'g1': {'guid': 'g1', 'a': 1, 'b': 2}}


class Recorder(http.server.BaseHTTPRequestHandler):
    seen = []

    def do_GET(self):  # noqa: N802
        Recorder.seen.append(self.headers.get('authorization'))
        self.send_response(200)
        self.send_header('content-type', 'text/plain')
        self.end_headers()
        self.wfile.write(b'green\n')

    def log_message(self, *args):
        pass


@pytest.mark.parametrize('name', ['elasticsearch', 'opensearch'])
def test_each_setting_sends_its_authorization(name, tmp_path):
    server = http.server.HTTPServer(('127.0.0.1', 0), Recorder)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    Recorder.seen.clear()
    try:
        for auth in (dict(username='u', password='p'),
                     dict(api_key_id='id', api_key='key'),
                     dict(bearer_token='token'), {}):
            result = run((name, None, None), [], tmp_path, flags=('--test_connection',),
                         scheme='http', host='127.0.0.1', port=port, table='t', **auth)
            assert result.returncode == 0, result.stdout[-2000:]
    finally:
        server.shutdown()
    encoded = lambda text: base64.b64encode(text.encode()).decode()  # noqa: E731
    assert Recorder.seen == [f"Basic {encoded('u:p')}", f"ApiKey {encoded('id:key')}",
                             'Bearer token', None]
