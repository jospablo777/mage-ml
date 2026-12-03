"""
The MongoDB Singer destination on the engine where it differs from the Python program on
purpose: ACTIVATE_VERSION removes the documents of older versions, null is never written as
the text "None", a field typed by anyOf is written, the state goes to standard output without
--state, and a connection test names a database that is missing.
"""
import json
import subprocess

from integration_tests.postgres.test_integrations import singer_binary


def run(mongodb_url, database, tmp_path, lines, state=True, flags=(), **config):
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in lines) + '\n')
    settings = json.dumps(dict(connection_string=mongodb_url, db_name=database, **config))
    command = [str(singer_binary()), 'singer', 'destination', 'mongodb', '--config_json',
               settings, '--input_file_path', str(input_path), *flags]
    if state:
        command += ['--state', str(tmp_path / 'state.json')]
    return subprocess.run(command, capture_output=True, text=True, timeout=300)


def schema(properties, keys=()):
    return dict(type='SCHEMA', stream='s', key_properties=list(keys),
                schema=dict(type='object', properties=properties))


def record(version=None, **values):
    message = dict(type='RECORD', stream='s', record=values)
    if version is not None:
        message['version'] = version
    return message


PROPERTIES = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}


def test_activate_version_removes_older_documents(mongodb_url, mongo, tmp_path):
    """A full table sync with versions (as the MongoDB source sends it): the documents of the
    earlier version that the new one did not write again are removed."""
    first = [schema(PROPERTIES, keys=['id']), dict(type='ACTIVATE_VERSION', stream='s',
                                                    version=1)]
    first += [record(version=1, id=i, v=f'one {i}') for i in range(5)]
    first.append(dict(type='ACTIVATE_VERSION', stream='s', version=1))
    result = run(mongodb_url, mongo.name, tmp_path, first, table_name='t')
    assert result.returncode == 0, result.stdout[-3000:]
    mongo['t'].insert_one({'id': 99, 'v': 'written by hand, no version'})

    second = [schema(PROPERTIES, keys=['id'])]
    second += [record(version=2, id=i, v=f'two {i}') for i in (1, 3)]
    second.append(dict(type='ACTIVATE_VERSION', stream='s', version=2))
    result = run(mongodb_url, mongo.name, tmp_path, second, table_name='t')
    assert result.returncode == 0, result.stdout[-3000:]

    kept = sorted((d['id'], d['v'], d['_sdc_table_version']) for d in mongo['t'].find())
    assert kept == [(1, 'two 1', 2), (3, 'two 3', 2)]


def test_null_in_a_string_column_without_null_fails(mongodb_url, mongo, tmp_path):
    """The Python program stored the text "None"; the record breaks its schema."""
    lines = [schema({'id': {'type': ['integer']}, 's': {'type': ['string']}}),
             record(id=1, s=None)]
    result = run(mongodb_url, mongo.name, tmp_path, lines, table_name='t')
    assert result.returncode != 0
    assert 'data.s must be string' in result.stdout + result.stderr
    assert mongo['t'].count_documents({}) == 0


def test_a_field_typed_by_any_of_is_written(mongodb_url, mongo, tmp_path):
    """The Python program failed every record with a KeyError on such a field."""
    properties = {'id': {'type': ['integer']},
                  'either': {'anyOf': [{'type': 'string'}, {'type': 'integer'}]}}
    lines = [schema(properties), record(id=1, either='x'), record(id=2, either=7)]
    result = run(mongodb_url, mongo.name, tmp_path, lines, table_name='t')
    assert result.returncode == 0, result.stdout[-3000:]
    assert sorted((d['id'], d['either']) for d in mongo['t'].find()) == [(1, 'x'), (2, 7)]

    bad = [schema(properties), record(id=3, either=1.5)]
    assert run(mongodb_url, mongo.name, tmp_path, bad, table_name='t').returncode != 0


def test_the_state_goes_to_standard_output_without_a_state_file(mongodb_url, mongo,
                                                                   tmp_path):
    """The Python program failed after writing its records when --state was missing."""
    lines = [schema(PROPERTIES), record(id=1),
             dict(type='STATE', value={'bookmarks': {'s': {'id': 1}}})]
    result = run(mongodb_url, mongo.name, tmp_path, lines, state=False, table_name='t')
    assert result.returncode == 0, result.stdout[-3000:]
    assert '{"bookmarks": {"s": {"id": 1}}}' in result.stdout.splitlines()
    assert mongo['t'].count_documents({}) == 1


def test_a_connection_test_needs_the_database(mongodb_url, mongo, tmp_path):
    missing = run(mongodb_url, mongo.name, tmp_path, [], flags=('--test_connection',))
    assert missing.returncode != 0
    assert 'DB Name not found in client' in missing.stdout + missing.stderr
    mongo['t'].insert_one({'made': True})
    found = run(mongodb_url, mongo.name, tmp_path, [], flags=('--test_connection',))
    assert found.returncode == 0, found.stdout[-3000:]


def test_keys_get_an_index_unless_one_serves_them(mongodb_url, mongo, tmp_path):
    """Each upsert finds its document by the keys: without an index on them, every record
    read the whole collection."""
    properties = {'id': {'type': ['integer']}, 'region': {'type': ['string']}}
    lines = [schema(properties, keys=['id', 'region'])] + [
        record(id=i, region='eu') for i in range(3)]
    assert run(mongodb_url, mongo.name, tmp_path, lines, table_name='made').returncode == 0
    keys = [list(index['key']) for index in mongo['made'].list_indexes()]
    assert ['id', 'region'] in keys

    mongo['served'].create_index([('region', 1), ('id', -1), ('other', 1)])
    assert run(mongodb_url, mongo.name, tmp_path, lines, table_name='served').returncode == 0
    assert len(list(mongo['served'].list_indexes())) == 2

    by_id = [schema({'_id': {'type': ['string']}}, keys=['_id']), record(_id='a')]
    assert run(mongodb_url, mongo.name, tmp_path, by_id, table_name='ids').returncode == 0
    assert [list(index['key']) for index in mongo['ids'].list_indexes()] == [['_id']]
