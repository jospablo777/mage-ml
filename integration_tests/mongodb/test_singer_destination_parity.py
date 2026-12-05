"""
The MongoDB Singer destination (`mage-service singer destination mongodb`, ADR-0050) against
what MageML's Python destination wrote for the same Singer lines (recorded in
singer_expected/mongodb.json while it existed): every document with its BSON types and field
order, the collections written, the state and whether the run failed. Odd input on purpose:
integers at the 32 and 64 bit edges, dates with and without offsets, values the destination
converts to the schema's types, keys, object ids, names that need quoting, a schema that
changes mid-run, record metadata, and batches past 100,000 records.
"""
import json
import subprocess
import sys

from bson import json_util
from bson.json_util import CANONICAL_JSON_OPTIONS

from integration_tests.mongodb.test_integrations import DESTINATION
from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import compact, expected

# Record metadata whose values are the time of the run.
RUN_TIMES = ('_sdc_extracted_at', '_sdc_received_at', '_sdc_batched_at', '_sdc_sequence')


def write(program, mongodb_url, database, lines, tmp_path, **config):
    """Runs one destination on the lines; returns (exit code, state, output)."""
    folder = tmp_path / program
    folder.mkdir(exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in lines) + '\n')
    state_path = folder / 'state.json'
    if state_path.exists():
        state_path.unlink()
    settings = json.dumps(dict(connection_string=mongodb_url, db_name=database, **config))
    arguments = ['--config_json', settings, '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        command = [sys.executable, str(DESTINATION), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'destination', 'mongodb',
                   '--log_to_stdout', '1', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=3600)
    state = json.loads(state_path.read_text()) if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def documents(collection, keep_ids, sort_fields):
    """The collection's documents as canonical extended JSON, sorted; generated ids out.
    Upserted documents' fields are compared sorted: the server orders a new document's key
    fields as its query planner happens to (one Python run held both orders)."""
    found = []
    for document in collection.find():
        if not keep_ids:
            document.pop('_id', None)
        for name in RUN_TIMES:
            if name in document:
                document[name] = f'<{type(document[name]).__name__}>'
        if sort_fields:
            document = dict(sorted(document.items()))
        found.append(json_util.dumps(document, json_options=CANONICAL_JSON_OPTIONS))
    return compact(sorted(found))


def contents(client, database, result, keep_ids, sort_fields=False):
    code, state, output = result
    if code != 0:
        return dict(failed=True)
    db = client[database]
    return dict(
        state=state,
        collections={name: documents(db[name], keep_ids, sort_fields)
                     for name in sorted(db.list_collection_names())},
    )


def check(key, mongodb_url, mongo, lines, tmp_path, keep_ids=False, runs=1, upserts=False,
          check_fallback=True, **config):
    """The lines through each program into a database of its own (`runs` times): the same
    documents, collections and state as the Python program wrote. `check_fallback=False`
    leaves the Python fallback unchecked on the case (it upserts one document at a time, past
    the test's time limit on large inputs)."""
    client = mongo.client
    names = {program: f'{mongo.name}_{program[:2]}' for program in ('python', 'rust')}

    def run(program):
        result = None
        for _ in range(runs):
            result = write(program, mongodb_url, names[program], lines, tmp_path, **config)
            if result[0] != 0:
                break
        return result

    try:
        def compute():
            return contents(client, names['python'], run('python'), keep_ids, upserts)

        want = expected('mongodb', key, compute if check_fallback else None)
        rust = run('rust')
        got = contents(client, names['rust'], rust, keep_ids, upserts)
        assert got == want, rust[2][-3000:]
        return rust
    finally:
        for name in names.values():
            client.drop_database(name)


def schema(stream, properties, keys=(), **extra):
    return dict(type='SCHEMA', stream=stream, key_properties=list(keys),
                schema=dict(type='object', properties=properties), **extra)


def record(stream, **values):
    return dict(type='RECORD', stream=stream, record=values)


def state(**value):
    return dict(type='STATE', value=value)


TYPES = {
    'i': {'type': ['null', 'integer']}, 'n': {'type': ['null', 'number']},
    's': {'type': ['null', 'string']}, 'b': {'type': ['null', 'boolean']},
    'o': {'type': ['null', 'object']}, 'a': {'type': ['null', 'array']},
    'at': {'type': ['null', 'string'], 'format': 'date-time'},
    'day': {'type': ['null', 'string'], 'format': 'date'},
    'clock': {'type': ['null', 'string'], 'format': 'time'},
}


def test_values_and_their_bson_types(mongodb_url, mongo, tmp_path):
    lines = [schema('values', TYPES)] + [
        record('values', i=1, n=0.5, s='ñ "q"', b=True, o={'k': [1, {'x': None}]}, a=[1, 'two'],
               at='2024-01-02T03:04:05.123456+02:00', day='2024-05-06', clock='12:34:56'),
        record('values', i=2**31 - 1, n=1e300, s='', b=False, o={}, a=[],
               at='2024-01-02T03:04:05z', day='2024-02-29', clock=None),
        record('values', i=2**31, n=-0.0, at='2024-01-02t03:04:05.999999-05:30'),
        record('values', i=-2**63, n=2**53 + 1, at='1969-12-31T23:59:59.999500+00:00'),
        record('values', i=2**63 - 1, o={'deep': {'n': 2**40, 'f': 1.25, 'l': [[1], [True]]}}),
        record('values', i=None, n=None, s=None, b=None, o=None, a=None, at=None, day=None),
        record('values'),
        state(bookmarks={'values': {'i': 2}}),
    ]
    check('values', mongodb_url, mongo, lines, tmp_path, table_name='target')


def test_values_converted_to_the_schema_types(mongodb_url, mongo, tmp_path):
    """The MongoDB sink converts a value of another type to its column's single type."""
    lines = [schema('converted', TYPES)] + [
        record('converted', i='42', n='1.5', s=5, b='yes', o='{"a": [1, 2]}', a="['x', 'y']"),
        record('converted', i=' -7 ', n=3, s=1.5, b='0', a='[1, {"k": None}]'),
        record('converted', i=True, n=True, s=True, b=1, o='{}', a='[]'),
        record('converted', i=1.9, n='-1e3', s={'a': 1, 'b': [None, 'x']}, b='Off'),
        record('converted', i='1_000', s=['t', 2]),
    ]
    check('converted', mongodb_url, mongo, lines, tmp_path, table_name='target')


def test_object_ids_as_keys(mongodb_url, mongo, tmp_path):
    """An _id key that is an ObjectId's hex text is stored as the ObjectId; other text as
    itself."""
    properties = {'_id': {'type': ['string']}, 'v': {'type': ['null', 'integer']},
                  'note': {'type': ['null', 'string']}}
    lines = [schema('ids', properties, keys=['_id'])] + [
        record('ids', _id='0123456789abcdef01234567', v=1, note='first'),
        record('ids', _id='order-1', v=2),
        record('ids', _id='0123456789abcdef01234567', v=4),
        record('ids', _id='ABCDEFabcdef012345678901', v=5),
        record('ids', _id='0123456789abcdef0123456', v=6),
        state(bookmarks={'ids': {'v': 6}}),
    ]
    # Twice: the second run updates every document it wrote the first time.
    check('object_ids', mongodb_url, mongo, lines, tmp_path, upserts=True, keep_ids=True, runs=2,
          table_name='target')


def test_every_key_selects_the_document(mongodb_url, mongo, tmp_path):
    properties = {'id': {'type': ['integer']}, 'region': {'type': ['string']},
                  'v': {'type': ['null', 'integer']}, 'note': {'type': ['null', 'string']}}
    lines = [schema('keyed', properties, keys=['id', 'region'])] + [
        record('keyed', id=1, region='eu', v=1, note='first'),
        record('keyed', id=1, region='us', v=2),
        record('keyed', id=1, region='eu', v=3),
        record('keyed', id=2, region='eu', v=4, note=None),
        state(bookmarks={'keyed': {'v': 4}}),
    ]
    check('keyed', mongodb_url, mongo, lines, tmp_path, upserts=True, runs=2, table_name='target')


def test_collections_named_after_their_streams(mongodb_url, mongo, tmp_path):
    """Without table_name, each stream's collection is its name, URL quoted."""
    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}
    lines = [
        schema('orders', properties, keys=['id']),
        record('orders', id=1, v='a'),
        schema('public-line items/ü', properties),
        record('public-line items/ü', id=1, v='b'),
        record('orders', id=1, v='c'),
        # A changed schema: the records before it are written first.
        schema('orders', {**properties, 'extra': {'type': ['null', 'boolean']}}, keys=['id']),
        record('orders', id=2, v='d', extra=True),
        state(bookmarks={'orders': {'id': 2}}),
    ]
    check('stream_names', mongodb_url, mongo, lines, tmp_path, upserts=True)


def test_record_metadata(mongodb_url, mongo, tmp_path):
    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}}
    lines = [
        schema('meta', properties, keys=['id']),
        dict(type='RECORD', stream='meta', record={'id': 1, 'v': 'a'},
             time_extracted='2024-01-02T03:04:05.000006Z'),
        dict(type='RECORD', stream='meta', record={'id': 2, 'v': 'b', '_sdc_deleted_at':
                                                   '2024-03-04T00:00:00Z'}),
        record('meta', id=3, _sdc_table_version=7),
    ]
    check('metadata', mongodb_url, mongo, lines, tmp_path, upserts=True, add_record_metadata=True,
          table_name='target')


def test_batches_past_the_sink_size(mongodb_url, mongo, tmp_path):
    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']},
                  'at': {'type': ['null', 'string'], 'format': 'date-time'}}
    rows = [record('big', id=i, v=f'v{i % 97}', at=f'2024-01-01T00:00:{i % 60:02d}Z')
            for i in range(120_000)]
    lines = [schema('big', properties, keys=['id'])] + rows + [state(bookmarks={'big': 1})]
    check('batches', mongodb_url, mongo, lines, tmp_path, upserts=True, check_fallback=False,
          table_name='target')


def test_what_python_failed_on_fails(mongodb_url, mongo, tmp_path):
    """Each case failed the Python destination too (recorded)."""
    properties = {'id': {'type': ['integer']}, 'at': {'type': ['null', 'string'],
                                                      'format': 'date-time'}}
    cases = {
        'unknown_field': [schema('s', properties), record('s', id=1, other='x')],
        'not_an_integer': [schema('s', properties), record('s', id='seven')],
        'not_a_date': [schema('s', properties), record('s', id=1, at='not a date')],
        'past_64_bits': [schema('s', properties), record('s', id=2**64)],
        'record_before_schema': [record('s', id=1)],
        'none_of_the_types': [
            schema('s', {'id': {'type': ['integer', 'string']}}), record('s', id=[1])],
        'number_not_number': [schema('s', {'n': {'type': ['number']}}), record('s', n='x1')],
        'date_time_with_a_space': [schema('s', properties),
                                   record('s', id=1, at='2024-01-02 03:04:05')],
        'date_time_without_offset': [schema('s', properties),
                                     record('s', id=1, at='2024-01-02T03:04:05')],
        'date_with_a_time': [schema('s', {'d': {'type': ['string'], 'format': 'date'}}),
                             record('s', d='2024-02-29T10:00:00')],
        'date_out_of_range': [schema('s', {'d': {'type': ['string'], 'format': 'date'}}),
                              record('s', d='2023-02-29')],
        'time_with_an_offset': [schema('s', {'t': {'type': ['string'], 'format': 'time'}}),
                                record('s', t='12:34:56Z')],
        'email_without_at': [schema('s', {'e': {'type': ['string'], 'format': 'email'}}),
                             record('s', e='nobody')],
        'ipv4_leading_zero': [schema('s', {'ip': {'type': ['string'], 'format': 'ipv4'}}),
                              record('s', ip='10.0.0.01')],
        'uuid_without_hyphens': [schema('s', {'u': {'type': ['string'], 'format': 'uuid'}}),
                                 record('s', u='0123456789abcdef0123456789abcdef')],
        'boolean_not_boolean': [schema('s', {'b': {'type': ['boolean']}}), record('s', b=2)],
    }
    for name, lines in cases.items():
        check(f'fails_{name}', mongodb_url, mongo, lines, tmp_path, table_name='target')
