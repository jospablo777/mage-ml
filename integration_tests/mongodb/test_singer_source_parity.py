"""
The MongoDB Singer source (`mage-service singer source mongodb`, ADR-0050) against what
MageML's Python source wrote for the same collections, catalog, state and query (recorded in
singer_expected/mongodb_source.json while it existed): the discovered catalog, and every
SCHEMA, RECORD, STATE and ACTIVATE_VERSION line with its keys sorted and its numbers as
their text. A run's own values (each sync's version, the time read, oplog positions and
delete times) are replaced by placeholders. Every BSON type, nested and in lists; full table
syncs, one resumed; incremental bookmarks of several types; counts; samples. (LOG_BASED
failed in the Python source: test_singer_source.py.)
"""
import datetime as dt
import json
import subprocess
import sys
import uuid

import pytest
from bson import (
    Binary,
    Code,
    Decimal128,
    Int64,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from bson.dbref import DBRef

from integration_tests.mongodb.test_integrations import SOURCE, host_and_port
from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import canonical, expected

# Values a run makes: replaced, wherever they are, by their key.
RUN_VALUES = ('version', 'time_extracted', 'oplog_ts_time', 'oplog_ts_inc', '_sdc_deleted_at')


def oid(n):
    return ObjectId(f'{n:024x}')


def documents():
    """Every BSON type MongoDB stores, at the top level, nested and in lists."""
    start = dt.datetime(2026, 1, 2, 3, 4, 5, 123000)
    return [
        {'_id': oid(1), 'n': 1, 'i32': 7, 'i64': Int64(2**53 + 1), 'f': 0.5,
         'd128': Decimal128('12.340'), 'big128': Decimal128('1E+40'),
         's': 'ñ "q"\ttab', 'b': True, 'nil': None, 'at': start,
         'old': dt.datetime(1960, 5, 6, 7, 8, 9), 'ts': Timestamp(1767323045, 3),
         'ref': oid(99), 'bin': Binary(b'\x00\xffbytes'), 'uuid': uuid.UUID(int=42),
         'uuid_bin': Binary(uuid.UUID(int=43).bytes, 4), 're': Regex('^a.*', 'i'),
         'code': Code('function () { return 1; }'), 'scoped': Code('x', {'y': 1}),
         'dbref': DBRef('other', oid(7), 'otherdb'), 'min': MinKey(), 'max': MaxKey(),
         'doc': {'a': 1, 'at': start, 'deep': {'ids': [oid(2), oid(3)], 'nil': None}},
         'list': [1, 'two', 3.5, None, {'k': Decimal128('0.1')}, [start, True]],
         'ünïcode key': 'v', 'empty_doc': {}, 'empty_list': []},
        {'_id': oid(2), 'n': 2, 'i32': -2**31, 'i64': Int64(-2**63), 'f': -0.0, 's': '',
         'b': False, 'at': start + dt.timedelta(days=1), 'doc': {'a': 'text now'},
         'list': []},
        {'_id': oid(3), 'n': 3, 'at': None, 'i32': 'not a number', 'only_here': [{'x': 1}]},
    ]


@pytest.fixture
def source(mongodb_url, mongo, tmp_path):
    """A database with the typed collection and a larger one; the source's config file."""
    mongo['typed'].insert_many(documents())
    start = dt.datetime(2026, 1, 1)
    mongo['events'].insert_many([
        {'_id': oid(1000 + i), 'n': i, 'name': f'row {i}', 'updated_at':
         start + dt.timedelta(minutes=i), 'score': (i % 97) / 4} for i in range(2500)
    ])
    host, port = host_and_port(mongodb_url)
    config = tmp_path / 'source.json'
    config.write_text(json.dumps(dict(host=host, port=port, database=mongo.name,
                                      direct_connection='true')))
    return config


def run(program, config, arguments, timeout=600):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'mongodb'])
    result = subprocess.run([*command, '--config', str(config), *arguments],
                            capture_output=True, text=True, timeout=timeout)
    return result


def normalized(line):
    """A data line with a run's own values replaced; None for a log line."""
    if not line.startswith('{"type": '):
        return None
    if not line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"',
                            '{"type": "ACTIVATE_VERSION"')):
        return None
    message = json.loads(line, parse_constant=lambda c: f'#constant:{c}')

    def scrub(value):
        if isinstance(value, dict):
            return {k: (f'<{k}>' if k in RUN_VALUES and v is not None else scrub(v))
                    for k, v in value.items()}
        if isinstance(value, list):
            return [scrub(v) for v in value]
        return value

    return canonical(json.dumps(scrub(message)))


def data_lines(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [n for n in map(normalized, result.stdout.splitlines()) if n]


def catalog_of(config, tmp_path, program, replication_method='FULL_TABLE', stream=None,
               replication_key=None):
    found = run(program, config, ['--discover'])
    assert found.returncode == 0, found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    if stream:
        catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == stream]
    for entry in catalog['streams']:
        entry['replication_method'] = replication_method
        if replication_key:
            entry['replication_key'] = replication_key
            entry['bookmark_properties'] = [replication_key]
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / f'catalog_{program}_{stream}_{replication_method}.json'
    path.write_text(json.dumps(catalog))
    return catalog, path


def check(key, compute):
    """The engine's value as the Python source made it."""
    want = expected('mongodb_source', key, lambda: compute('python'))
    assert compute('rust') == want


def test_discovery(source, tmp_path):
    """The catalog as the source prints it, every stream's metadata as it is."""
    def compute(program):
        found = run(program, source, ['--discover'])
        assert found.returncode == 0, found.stderr[-3000:]
        text = found.stdout
        catalog = json.loads(text[text.index('{'):text.rindex('}') + 1])
        return sorted(catalog['streams'], key=lambda s: s['tap_stream_id'])

    check('discovery', compute)


def test_a_full_table_sync_of_every_type(source, tmp_path):
    def compute(program):
        _, path = catalog_of(source, tmp_path, program, stream='typed')
        return data_lines(run(program, source, ['--catalog', str(path)]))

    check('full_table_typed', compute)


def test_a_full_table_sync_resumed(source, tmp_path):
    """A run cut after the 1,200th document: the next one continues after it, in the same
    version."""
    state = {'bookmarks': {'events': {
        'version': 1700000000000, 'last_replication_method': 'FULL_TABLE',
        'max_id_value': str(oid(1000 + 2499)), 'max_id_type': 'ObjectId',
        'last_id_fetched': str(oid(1000 + 1199)), 'last_id_fetched_type': 'ObjectId',
    }}, 'currently_syncing': 'events'}

    def compute(program):
        _, path = catalog_of(source, tmp_path, program, stream='events')
        lines = data_lines(run(program, source, ['--catalog', str(path), '--state_json',
                                                 json.dumps(state)]))
        return dict(count=len(lines), first=lines[:6], last=lines[-4:])

    check('full_table_resumed', compute)


@pytest.mark.parametrize('replication_key', ['updated_at', 'n', '_id', 'score'])
def test_incremental_syncs(source, mongo, tmp_path, replication_key):
    """A first run, then documents added and changed, then a run from the first's state."""
    def compute(program):
        name = f'inc_{program[:2]}'
        start = dt.datetime(2026, 1, 1)
        mongo[name].drop()
        mongo[name].insert_many([
            {'_id': oid(3000 + i), 'n': i, 'updated_at': start + dt.timedelta(minutes=i),
             'score': (i % 97) / 4} for i in range(300)
        ])
        _, path = catalog_of(source, tmp_path, program, replication_method='INCREMENTAL',
                             stream=name, replication_key=replication_key)
        first = run(program, source, ['--catalog', str(path)])
        lines = data_lines(first)
        state = next(json.loads(line) for line in reversed(first.stdout.splitlines())
                     if line.startswith('{"type": "STATE"'))['value']
        mongo[name].insert_many([
            {'_id': oid(3000 + i), 'n': i, 'updated_at': start + dt.timedelta(minutes=i),
             'score': 30.0} for i in range(300, 310)
        ])
        mongo[name].update_one({'_id': oid(3299)}, {'$set': {'v': 'changed'}})
        second = data_lines(run(program, source, ['--catalog', str(path), '--state_json',
                                                  json.dumps(state)]))
        return dict(first_count=len(lines),
                    first=[line.replace(name, '<collection>')
                           for line in lines[:5] + lines[-4:]],
                    second=[line.replace(name, '<collection>') for line in second])

    check(f'incremental_{replication_key}', compute)


def test_a_float_json_cannot_hold_fails(source, mongo, tmp_path):
    """NaN and infinite floats: the Python source failed, as JSON has no such numbers."""
    mongo['floats'].insert_one({'_id': oid(1), 'f': float('nan')})

    def compute(program):
        _, path = catalog_of(source, tmp_path, program, stream='floats')
        return run(program, source, ['--catalog', str(path)]).returncode != 0

    check('nan_fails', compute)


def test_counts_and_samples(source, tmp_path):
    def compute(program):
        _, path = catalog_of(source, tmp_path, program, replication_method='INCREMENTAL',
                             stream='events', replication_key='n')
        counts = {}
        for name, state in (('all', None), ('from_n', {'bookmarks': {'events': {
                'replication_key_value': '2000', 'replication_key_type': 'int'}}})):
            arguments = ['--catalog', str(path), '--count_records',
                         '--selected_streams_json', '["events"]']
            if state:
                arguments += ['--state_json', json.dumps(state)]
            result = run(program, source, arguments)
            assert result.returncode == 0, result.stderr[-3000:]
            counts[name] = json.loads(next(line for line in result.stdout.splitlines()
                                           if line.startswith('[')))
        _, typed = catalog_of(source, tmp_path, program, stream='typed')
        sample = run(program, source, ['--catalog', str(typed), '--load_sample_data',
                                       '--selected_streams_json', '["typed"]'])
        assert sample.returncode == 0, sample.stderr[-3000:]
        samples = [json.loads(line) for line in sample.stdout.splitlines()
                   if '"SAMPLE_DATA"' in line]
        return dict(counts=counts, samples=samples)

    check('counts_and_samples', compute)
