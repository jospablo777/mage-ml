"""
The MongoDB Singer source on the engine beyond what the Python program's recordings cover:
LOG_BASED through the change stream (the Python program failed on it), a connection URI as
the host, the lines written into --output_file_path, and the connection test.
"""
import json
import subprocess

from integration_tests.mongodb.test_integrations import (
    discover,
    host_and_port,
    select,
    source_command,
)


def run(arguments):
    return subprocess.run([*source_command(), *map(str, arguments)], capture_output=True,
                          text=True, timeout=120)


def messages(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line) for line in result.stdout.splitlines()
            if line.startswith('{"type": ')]


def test_log_based_reads_the_changes_after_the_copy(mongodb_url, mongo, tmp_path):
    """The first run copies the collection and keeps its change stream's position; the next
    reads what changed since: inserts, updates (the whole document) and deletes, then
    nothing once caught up. (The Python source failed on LOG_BASED, I-725.)"""
    mongo['s'].insert_many([{'_id': i, 'n': i, 'v': f'v{i}'} for i in range(5)])
    config, catalog = discover(mongodb_url, mongo.name, tmp_path)
    path = select(catalog, tmp_path, 'LOG_BASED')

    first = messages(run(['--config', config, '--catalog', path]))
    schema = next(m for m in first if m['type'] == 'SCHEMA')
    assert schema['key_properties'] == ['_id']
    assert schema['unique_constraints'] == ['_id']
    assert schema['schema']['properties']['_mage_deleted_at']['format'] == 'date-time'
    assert sorted(m['record']['_id'] for m in first if m['type'] == 'RECORD') == [0, 1, 2, 3, 4]
    state = [m for m in first if m['type'] == 'STATE'][-1]['value']
    assert state['bookmarks']['s']['resume_token']
    assert state['bookmarks']['s']['initial_full_table_complete'] is True

    mongo['s'].insert_one({'_id': 100, 'n': 100, 'v': 'new'})
    mongo['s'].update_one({'_id': 1}, {'$set': {'v': 'changed'}})
    mongo['s'].delete_one({'_id': 2})
    second = messages(run(['--config', config, '--catalog', path, '--state_json',
                           json.dumps(state)]))
    records = [m['record'] for m in second if m['type'] == 'RECORD']
    assert [r['_id'] for r in records] == [100, 1, 2]
    assert records[0] == {'_id': 100, 'n': 100, 'v': 'new', '_mage_deleted_at': None}
    assert records[1] == {'_id': 1, 'n': 1, 'v': 'changed', '_mage_deleted_at': None}
    assert set(records[2]) == {'_id', '_mage_deleted_at'} and records[2]['_mage_deleted_at']
    later = [m for m in second if m['type'] == 'STATE'][-1]['value']
    assert later['bookmarks']['s']['resume_token'] != state['bookmarks']['s']['resume_token']

    third = messages(run(['--config', config, '--catalog', path, '--state_json',
                          json.dumps(later)]))
    assert [m for m in third if m['type'] == 'RECORD'] == []


def test_log_based_counts_one(mongodb_url, mongo, tmp_path):
    """As the Python source answered: a LOG_BASED stream's count is 1."""
    mongo['s'].insert_many([{'n': i} for i in range(3)])
    config, catalog = discover(mongodb_url, mongo.name, tmp_path)
    result = run(['--config', config, '--catalog', select(catalog, tmp_path, 'LOG_BASED'),
                  '--count_records', '--selected_streams_json', '["s"]'])
    assert result.returncode == 0, result.stderr[-2000:]
    assert '"count": 1' in result.stdout


def test_a_connection_uri_as_the_host(mongodb_url, mongo, tmp_path):
    mongo['s'].insert_many([{'n': i} for i in range(3)])
    host, port = host_and_port(mongodb_url)
    config = tmp_path / 'uri.json'
    config.write_text(json.dumps(dict(
        host=f'mongodb://{host}:{port}/?directConnection=true', database=mongo.name)))
    result = run(['--config', config, '--discover'])
    assert result.returncode == 0, result.stderr[-2000:]
    catalog = json.loads(result.stdout[result.stdout.index('{'):result.stdout.rindex('}') + 1])
    assert [s['tap_stream_id'] for s in catalog['streams']] == ['s']


def test_lines_go_into_the_output_file(mongodb_url, mongo, tmp_path):
    """As Mage runs the source: the lines into the file, the logs on standard output."""
    mongo['s'].insert_many([{'n': i} for i in range(2500)])
    config, catalog = discover(mongodb_url, mongo.name, tmp_path)
    output = tmp_path / 'lines.jsonl'
    result = run(['--config', config, '--catalog', select(catalog, tmp_path),
                  '--output_file_path', output, '--log_to_stdout', '1'])
    assert result.returncode == 0, result.stdout[-2000:]
    lines = [json.loads(line) for line in output.read_text().splitlines()]
    kinds = [line['type'] for line in lines]
    assert kinds.count('RECORD') == 2500
    # A STATE every 1,000 documents, as the Python tap wrote them.
    assert kinds.count('STATE') == 2 + 1 + 2
    assert '"RECORD"' not in result.stdout
    assert 'Sync for stream s completed.' in result.stdout


def test_the_connection_test(mongodb_url, mongo, tmp_path):
    config, _ = discover(mongodb_url, mongo.name, tmp_path)
    assert run(['--config', config, '--test_connection']).returncode == 0
    broken = tmp_path / 'broken.json'
    broken.write_text(json.dumps(dict(host='127.0.0.1', port=1, database='x',
                                      direct_connection='true')))
    failed = run(['--config', broken, '--test_connection'])
    assert failed.returncode != 0


def test_uuid_and_binary_replication_keys(mongodb_url, mongo, tmp_path):
    """INCREMENTAL on a UUID key (BSON binary subtype 4) bookmarks the UUID's text as
    singer-io's tap-mongodb did (`replication_key_type: UUID`), and on a binary key its
    base64 (`bytes`); the next sync reads from the bookmark. Both failed in Python, whose
    pymongo read them as Binary, not a replication key type (SINGER_GAPS D2)."""
    import base64
    import uuid

    from bson import Binary

    def keyed(name, key_of):
        mongo[name].insert_many([{'n': i, 'key': key_of(i)} for i in range(1, 4)])
        config, catalog = discover(mongodb_url, mongo.name, tmp_path)
        catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == name]
        for stream in catalog['streams']:
            stream['replication_key'] = 'key'
        path = select(catalog, tmp_path, 'INCREMENTAL', replication_key='key')
        first = messages(run(['--config', config, '--catalog', path]))
        assert [m['record']['n'] for m in first if m['type'] == 'RECORD'] == [1, 2, 3]
        state = [m for m in first if m['type'] == 'STATE'][-1]['value']
        mongo[name].insert_many([{'n': i, 'key': key_of(i)} for i in range(4, 6)])
        second = messages(run(['--config', config, '--catalog', path, '--state_json',
                               json.dumps(state)]))
        # From the bookmark ($gte): the last row again, then the new ones.
        assert [m['record']['n'] for m in second if m['type'] == 'RECORD'] == [3, 4, 5]
        return state['bookmarks'][name]

    bookmark = keyed('by_uuid', lambda i: Binary.from_uuid(uuid.UUID(int=i)))
    assert bookmark['replication_key_type'] == 'UUID'
    assert bookmark['replication_key_value'] == str(uuid.UUID(int=3))
    bookmark = keyed('by_bytes', lambda i: Binary(bytes([0, i])))
    assert bookmark['replication_key_type'] == 'bytes'
    assert bookmark['replication_key_value'] == base64.b64encode(bytes([0, 3])).decode()
