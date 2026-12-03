"""
The Google Cloud Storage Singer source on the engine beyond the Python program's
recordings: what it got wrong. With several streams selected it wrote every selected
stream's objects into each stream; it decoded Latin-1 CSV as another encoding.
"""
import json
import subprocess

from integration_tests.postgres.test_integrations import singer_binary


def run(config, arguments, timeout=300):
    return subprocess.run([str(singer_binary()), 'singer', 'source', 'google_cloud_storage',
                           '--config_json', json.dumps(config), *map(str, arguments)],
                          capture_output=True, text=True, timeout=timeout)


def sync(gcs, tmp_path, **config):
    config = dict(dict(bucket=gcs.name, file_type='csv', prefix=''), **config)
    found = run(config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    names = [s['tap_stream_id'] for s in catalog['streams']]
    result = run(config, ['--catalog', path, '--selected_streams_json', json.dumps(names)])
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    by_stream = {}
    for line in result.stdout.splitlines():
        if line.startswith('{"type": "RECORD"'):
            message = json.loads(line)
            by_stream.setdefault(message['stream'], []).append(message['record'])
    return by_stream


def test_each_stream_reads_its_own_objects(gcs, tmp_path):
    gcs.blob('a.csv').upload_from_string(b'n\n1\n2\n')
    gcs.blob('b.csv').upload_from_string(b'm\nx\n')
    assert sync(gcs, tmp_path) == {'a': [{'n': 1}, {'n': 2}], 'b': [{'m': 'x'}]}


def test_latin1_is_decoded(gcs, tmp_path):
    gcs.blob('l.csv').upload_from_string('name\ncafé crème brûlée\n'.encode('latin-1'))
    assert sync(gcs, tmp_path) == {'l': [{'name': 'café crème brûlée'}]}


def test_credentials_info_is_a_service_account_key(gcs):
    """A key that is not a service account's fails with what is wrong, before any request."""
    result = run(dict(bucket=gcs.name, file_type='csv',
                      credentials_info=dict(type='service_account', client_email='x')),
                 ['--test_connection'])
    assert result.returncode != 0
