"""
The api Singer source on the engine beyond the Python program's recordings: what the Python
source got wrong. A URL's own query (it wrote a=1 as a=['1']), an answer other than 2xx (it
read the error's body as data), a JSON object answer (it failed), samples and counts.
"""
import http.server
import json
import subprocess
import threading

import pytest

from integration_tests.api_source.test_singer_source_parity import Server, run


class Errors(Server):
    def do_GET(self):
        if self.path.startswith('/error'):
            data = json.dumps({'error': 'quota exceeded'}).encode()
            self.send_response(500)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif self.path.startswith('/object'):
            data = json.dumps({'id': 1, 'name': 'only'}).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.answer()


@pytest.fixture(scope='module')
def server():
    httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Errors)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{httpd.server_address[1]}'
    httpd.shutdown()


def records(config, tmp_path):
    found = run('rust', config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    result = run('rust', config, ['--catalog', str(path)])
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return catalog, [json.loads(line)['record'] for line in result.stdout.splitlines()
                     if line.startswith('{"type": "RECORD"')]


def test_a_urls_own_query_is_kept(server, tmp_path):
    _, [echo] = records(dict(url=f'{server}/echo?a=1&b=2', query={'b': '3', 'c': 'x y'}),
                        tmp_path)
    assert echo['query'] == {'a': ['1'], 'b': ['3'], 'c': ['x y']}


def test_an_error_answer_fails_with_its_status(server):
    result = run('rust', dict(url=f'{server}/error'), ['--discover'])
    assert result.returncode != 0
    assert 'The API answered 500' in result.stdout + result.stderr
    assert 'quota exceeded' in result.stdout + result.stderr


def test_a_json_object_is_one_row(server, tmp_path):
    catalog, rows = records(dict(url=f'{server}/object'), tmp_path)
    assert rows == [{'id': 1, 'name': 'only'}]
    assert catalog['streams'][0]['schema']['properties']['id'] == {'type': ['null', 'integer']}


def test_samples_and_counts(server, tmp_path):
    config = dict(url=f'{server}/csv', has_header=True)
    found = run('rust', config, ['--discover'])
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for item in catalog['streams'][0]['metadata']:
        item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    sample = run('rust', config, ['--catalog', str(path), '--load_sample_data',
                                  '--selected_streams_json', '["api"]'])
    assert sample.returncode == 0, sample.stderr[-3000:]
    [line] = [json.loads(line) for line in sample.stdout.splitlines() if 'SAMPLE_DATA' in line]
    assert json.loads(line['sample_data'])['name'] == {'0': 'ann', '1': 'b, ob', '2': None}
    counts = run('rust', config, ['--catalog', str(path), '--count_records',
                                  '--selected_streams_json', '["api"]'])
    assert '"count": 0' in counts.stdout


def test_the_engine_has_no_python_fallback(server):
    """The program runs as the engine's: the Python program is gone (ADR-0050)."""
    from integration_tests.postgres.test_integrations import singer_binary

    listed = subprocess.run([str(singer_binary()), 'singer', 'source', 'list'],
                            capture_output=True, text=True, check=True).stdout.split()
    assert 'api' in listed


def test_a_json_header_sends_the_payload_as_json(server, tmp_path):
    """The docs' POST example: Python sent a form under the JSON Content-Type."""
    _, [echo] = records(dict(url=f'{server}/echo', method='POST',
                             payload={'user': {'first_name': 'Urza', 'power': 10}},
                             headers={'Content-Type': 'application/json'}), tmp_path)
    assert echo['content_type'] == 'application/json'
    assert json.loads(echo['body']) == {'user': {'first_name': 'Urza', 'power': 10}}
