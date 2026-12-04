"""
The Elasticsearch and OpenSearch Singer destinations (`mage-service singer destination
elasticsearch` and `opensearch`, ADR-0050) against what MageML's Python destinations wrote
for the same Singer lines (recorded in singer_expected/<name>.json while they existed): the
indices made, each document's source, its id where a metadata field sets it, the state and
whether the run failed. Odd input on purpose: every JSON type, dates with and without
offsets, index names from record fields (nested, in lists), metadata fields, small bulk
chunks, documents the cluster refuses.
"""
import json
import subprocess
import sys
import urllib.request
import uuid
from pathlib import Path

import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import compact, expected

ROOT = Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
# The Python programs, removed (ADR-0050): the recordings came from them.
PROGRAMS = {name: ROOT / 'destinations' / name / '__init__.py'
            for name in ('elasticsearch', 'opensearch')}


@pytest.fixture(params=['elasticsearch', 'opensearch'])
def cluster(request):
    """(destination name, cluster URL) for each search engine."""
    name = request.param
    return name, request.getfixturevalue(f'{name}_url')


def call(url, method='GET', body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={'content-type': 'application/json'})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.loads(response.read() or b'null')
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise


def settings(url, table, **extra):
    scheme, rest = url.split('://')
    host, port = rest.rstrip('/').split(':')
    return dict(scheme=scheme, host=host, port=int(port), table=table, **extra)


def write(program, name, url, table, lines, tmp_path, **extra):
    """Runs one destination on the lines; returns (exit code, state, output)."""
    folder = tmp_path / f'{program}_{table}'
    folder.mkdir(exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in lines) + '\n')
    state_path = folder / 'state.json'
    config = json.dumps(settings(url, table, **extra))
    arguments = ['--config_json', config, '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        command = [sys.executable, str(PROGRAMS[name]), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'destination', name, '--log_to_stdout',
                   '1', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=900)
    state = json.loads(state_path.read_text()) if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def contents(url, table, result, keep_ids):
    """The indices whose names start with the table's (named with <table>), and each one's
    documents: their source, and their id when a metadata field set it."""
    code, state, _ = result
    if code != 0:
        return dict(failed=True)
    prefix = table.replace('_', '-')
    call(f'{url}/{prefix}*/_refresh', 'POST')
    names = sorted(i['index'] for i in call(f'{url}/_cat/indices/{prefix}*?format=json') or [])
    indices = {}
    for index in names:
        found = call(f'{url}/{index}/_search', 'POST', {'size': 10000, 'query': {'match_all': {}}})
        documents = [
            json.dumps(dict(_id=hit['_id'], **hit['_source']) if keep_ids else hit['_source'],
                       sort_keys=True, ensure_ascii=False)
            for hit in found['hits']['hits']
        ]
        indices[index.replace(prefix, '<table>', 1)] = compact(sorted(documents))
    return dict(state=state, indices=indices)


# Cases the Python OpenSearch program failed on every run (it called the logger with
# arguments Mage's logger does not take whenever a stream had index or metadata fields;
# fixed when it came back as the fallback): both write what the Elasticsearch program
# wrote for them.
AS_ELASTICSEARCH = {('opensearch', 'index_fields'), ('opensearch', 'metadata_ids')}


def check(key, cluster, lines, tmp_path, keep_ids=False, **extra):
    name, url = cluster
    tables = {program: f'it_{uuid.uuid4().hex[:10]}_{program[:2]}'
              for program in ('python', 'rust')}

    def run(program):
        return write(program, name, url, tables[program], lines, tmp_path, **extra)

    try:
        recorded = 'elasticsearch' if (name, key) in AS_ELASTICSEARCH else name
        want = expected(recorded, key, lambda: contents(url, tables['python'], run('python'),
                                                        keep_ids))
        rust = run('rust')
        got = contents(url, tables['rust'], rust, keep_ids)
        assert got == want, rust[2][-3000:]
        return rust
    finally:
        # By name: Elasticsearch refuses to delete by a wildcard.
        for table in tables.values():
            prefix = table.replace('_', '-')
            for index in call(f'{url}/_cat/indices/{prefix}*?format=json') or []:
                call(f"{url}/{index['index']}", 'DELETE')


def schema(stream, properties, keys=()):
    return dict(type='SCHEMA', stream=stream, key_properties=list(keys),
                schema=dict(type='object', properties=properties))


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


def test_values_and_dates(cluster, tmp_path):
    lines = [schema('values', TYPES)] + [
        record('values', i=1, n=0.5, s='ñ "q"', b=True, o={'k': [{'x': None}, {'x': 'y'}]},
               a=['one', 'two'],
               at='2024-01-02T03:04:05.123456+02:00', day='2024-05-06', clock='12:34:56'),
        record('values', i=2**53 + 1, n=1.5e20, s='', b=False, o={}, a=[],
               at='2024-01-02T03:04:05Z', day='2024-02-29', clock=None),
        record('values', i=-7, n=-0.0, at='2024-01-02T03:04:05.5-05:30'),
        record('values', i=None, n=None, s=None, b=None, o=None, a=None, at=None, day=None),
        record('values', extra='not in the schema'),
        state(bookmarks={'values': {'i': 2}}),
    ]
    check('values', cluster, lines, tmp_path)


def test_index_names_from_record_fields(cluster, tmp_path):
    properties = {'id': {'type': ['integer']}, 'region': {'type': ['string']},
                  'meta': {'type': ['object']}, 'tags': {'type': ['array']}}
    lines = [schema('orders', properties)] + [
        record('orders', id=i, region=('eu', 'us_west')[i % 2], meta={'kind': f'k{i % 3}'},
               tags=[f't{i % 2}', 'x'])
        for i in range(12)
    ]
    check('index_fields', cluster, lines, tmp_path,
          index_format='{{ stream_name }}-{{ region }}-{{ kind }}-{{ first_tag }}',
          # Per stream: the fields of another stream's records are not read.
          index_schema_fields={'orders': {'region': 'region', 'kind': '$.meta.kind',
                                          'first_tag': 'tags[0]'},
                               'other': {'unused': 'id'}})


def test_metadata_fields_set_ids(cluster, tmp_path):
    properties = {'guid': {'type': ['string']}, 'v': {'type': ['null', 'integer']}}
    lines = [schema('keyed', properties)] + [
        record('keyed', guid=f'g{i % 40}', v=i) for i in range(100)
    ] + [state(bookmarks={'keyed': {'v': 99}})]
    check('metadata_ids', cluster, lines, tmp_path, keep_ids=True,
          metadata_fields={'keyed': {'_id': 'guid'}})


def test_small_bulk_chunks(cluster, tmp_path):
    properties = {'id': {'type': ['integer']}, 'at': {'type': ['string'], 'format': 'date-time'}}
    lines = [schema('many', properties)] + [
        record('many', id=i, at=f'2024-01-01T00:00:{i % 60:02d}Z') for i in range(1234)
    ]
    check('chunks', cluster, lines, tmp_path, bulk_kwargs={'chunk_size': 100})


def test_documents_the_cluster_refuses(cluster, tmp_path):
    """A value that breaks the index's mapping fails the run."""
    properties = {'id': {'type': ['integer']}, 'v': {'type': ['null', 'object', 'string']}}
    lines = [schema('mixed', properties),
             record('mixed', id=1, v={'a': 1}), record('mixed', id=2, v='text'),
             record('mixed', id=3, v={'a': 2})]
    check('refused', cluster, lines, tmp_path)


def test_what_python_failed_on_fails(cluster, tmp_path):
    properties = {'id': {'type': ['integer']}, 'at': {'type': ['null', 'string'],
                                                      'format': 'date-time'}}
    cases = {
        'not_an_integer': [schema('s', properties), record('s', id='seven')],
        'not_a_date': [schema('s', properties), record('s', id=1, at='not a date')],
        'date_time_with_a_space': [schema('s', properties),
                                   record('s', id=1, at='2024-01-02 03:04:05')],
        'record_before_schema': [record('s', id=1)],
    }
    for name, lines in cases.items():
        check(f'fails_{name}', cluster, lines, tmp_path)
