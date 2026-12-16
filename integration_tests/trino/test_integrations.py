"""
The Trino destination of Mage's data integration pipelines (the engine's Singer program)
against Trino 483, run the way Mage runs it, in each catalog: memory, Iceberg and Delta
Lake. Parity with the Python program it replaced: test_singer_destination_parity.py.
"""
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
DESTINATION = ROOT / 'destinations' / 'trino' / '__init__.py'
# The destination's connector setting for each catalog.
CONNECTORS = {'memory': 'memory', 'iceberg': 'iceberg', 'delta': 'delta-lake'}

SCHEMA = {
    'properties': {
        'id': {'type': ['integer']},
        'big': {'type': ['null', 'integer']},
        'price': {'type': ['null', 'number']},
        'flag': {'type': ['null', 'boolean']},
        'name': {'type': ['null', 'string']},
        'created': {'type': ['null', 'string'], 'format': 'date-time'},
        'payload': {'type': ['null', 'object']},
        'tags': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
        'counts': {'type': ['null', 'array'], 'items': {'type': ['null', 'integer']}},
    },
    'type': 'object',
}
LONG_TEXT = 'ñ' * 1000
RECORDS = [
    {
        'id': 1, 'big': 2**63 - 1, 'price': 1.5, 'flag': True,
        'name': 'it\'s "quoted" \\ back \n newline 😀',
        'created': '2024-01-01T12:00:00.123456+00:00',
        'payload': {'a': "it's", 'b': [1, None], 'c': '\\'},
        'tags': ['a', "it's", 'x,y', '"q"'], 'counts': [1, 2],
    },
    {
        'id': 2, 'big': -(2**63), 'price': 1e300, 'flag': False, 'name': LONG_TEXT,
        'created': '1900-01-01T00:00:00+00:00', 'payload': {}, 'tags': [], 'counts': [],
    },
    {
        'id': 3, 'big': None, 'price': None, 'flag': None, 'name': None, 'created': None,
        'payload': None, 'tags': None, 'counts': None,
    },
]


def messages(records, **schema_message):
    return [
        dict(type='SCHEMA', stream='items', schema=json.loads(json.dumps(SCHEMA)),
             key_properties=['id'], replication_method='FULL_TABLE', **schema_message),
        *[dict(type='RECORD', stream='items', record=record) for record in records],
    ]


def write(trino_settings, catalog, schema, messages_, tmp_path):
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in messages_) + '\n')
    config = json.dumps(dict(
        catalog=catalog, connector=CONNECTORS[catalog], host=trino_settings['host'],
        port=trino_settings['port'], username=trino_settings['user'], schema=schema,
        table='items',
    ))
    from integration_tests.postgres.test_integrations import singer_binary

    result = subprocess.run(
        [str(singer_binary()), 'singer', 'destination', 'trino', '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=300,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]


def rows(tr):
    return tr(
        'SELECT id, big, price, flag, name, created, payload, tags, counts FROM items '
        'ORDER BY id'
    )


def test_values_arrive_unchanged(trino_settings, trino_catalog, trino_schema, tr, tmp_path):
    """
    Apostrophes became double quotes, so it's was written as it""s and JSON with an
    apostrophe was not JSON. Text was cut at 255 characters. In the memory connector, an
    apostrophe in an array failed the sync, arrays did not match their JSON columns, and
    objects were stored as JSON strings. Empty arrays became NULL.
    """
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS), tmp_path)

    first, second, third = rows(tr)
    assert first[:5] == [1, 2**63 - 1, 1.5, True, 'it\'s "quoted" \\ back \n newline 😀']
    assert json.loads(first[6]) == {'a': "it's", 'b': [1, None], 'c': '\\'}
    tags, counts = first[7:]
    if trino_catalog == 'memory':
        # The memory connector stores arrays as JSON.
        tags, counts = json.loads(tags), json.loads(counts)
    assert [tags, counts] == [['a', "it's", 'x,y', '"q"'], [1, 2]]
    assert second[:5] == [2, -(2**63), 1e300, False, LONG_TEXT]
    assert json.loads(second[6]) == {}
    # Empty arrays were written as NULL.
    assert second[7:] == [[], []] or [json.loads(v) for v in second[7:]] == [[], []]
    assert third == [3] + [None] * 8


def test_date_times(trino_settings, trino_catalog, trino_schema, tr, tmp_path):
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS), tmp_path)

    created = [row[5] for row in rows(tr)]
    assert created[0].startswith('2024-01-01') and '12:00:00.123456' in created[0]
    assert created[2] is None


def test_appends_and_new_columns(trino_settings, trino_catalog, trino_schema, tr, tmp_path):
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS[:1]), tmp_path)
    SCHEMA['properties']['extra'] = {'type': ['null', 'string']}
    try:
        write(trino_settings, trino_catalog, trino_schema,
              messages([dict(RECORDS[1], extra="it's new")]), tmp_path)
    finally:
        del SCHEMA['properties']['extra']

    # Trino's memory connector fails to read a column added after the table had rows
    # unless the query reads every column.
    columns = [row[0] for row in tr('DESCRIBE items')]
    extra = [(row[0], row[columns.index('extra')]) for row in tr('SELECT * FROM items ORDER BY id')]
    assert extra == [(1, None), (2, "it's new")]


def test_upserts(trino_settings, trino_catalog, trino_schema, tr, tmp_path):
    upsert = dict(unique_constraints=['id'], unique_conflict_method='UPDATE')
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS, **upsert), tmp_path)
    changed = dict(RECORDS[0], name="changed 'here'")

    write(trino_settings, trino_catalog, trino_schema, messages([changed], **upsert), tmp_path)

    if trino_catalog == 'memory':
        # The memory connector cannot MERGE, so the row is appended.
        assert tr('SELECT count(*) FROM items WHERE id = 1') == [[2]]
    else:
        assert tr('SELECT count(*), count(DISTINCT id) FROM items') == [[3, 3]]
        assert tr('SELECT name FROM items WHERE id = 1') == [["changed 'here'"]]


def test_several_new_columns(trino_settings, trino_catalog, trino_schema, tr, tmp_path):
    """Python's one ALTER TABLE for several columns failed (I-745): one each."""
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS[:1]), tmp_path)
    for name, kind in (('extra', 'string'), ('more', 'integer'), ('again', 'number')):
        SCHEMA['properties'][name] = {'type': ['null', kind]}
    try:
        write(trino_settings, trino_catalog, trino_schema,
              messages([dict(RECORDS[1], extra='x', more=7, again=0.5)]), tmp_path)
    finally:
        for name in ('extra', 'more', 'again'):
            del SCHEMA['properties'][name]
    columns = [row[0] for row in tr('DESCRIBE items')]
    assert {'extra', 'more', 'again'} <= set(columns)
    row = [r for r in tr('SELECT * FROM items ORDER BY id') if r[0] == 2][0]
    assert [row[columns.index(c)] for c in ('extra', 'more', 'again')] == ['x', 7, 0.5]


def test_truncate_before_a_full_table_sync(trino_settings, trino_catalog, trino_schema, tr,
                                           tmp_path):
    """--truncate_table empties the table (DELETE FROM), and says so when there is none."""
    import subprocess

    from integration_tests.postgres.test_integrations import singer_binary

    config = json.dumps(dict(
        catalog=trino_catalog, connector=CONNECTORS[trino_catalog],
        host=trino_settings['host'], port=trino_settings['port'],
        username=trino_settings['user'], schema=trino_schema, table='items'))
    command = [str(singer_binary()), 'singer', 'destination', 'trino', '--config_json',
               config, '--truncate_table', '--log_to_stdout', '1']
    nothing = subprocess.run(command, capture_output=True, text=True, timeout=120)
    assert nothing.returncode == 0, nothing.stdout[-2000:]
    assert 'does not exist yet, nothing to truncate' in nothing.stdout
    write(trino_settings, trino_catalog, trino_schema, messages(RECORDS), tmp_path)
    emptied = subprocess.run(command, capture_output=True, text=True, timeout=120)
    assert emptied.returncode == 0, emptied.stdout[-2000:]
    assert tr('SELECT count(*) FROM items') == [[0]]


def test_numbers_keep_every_digit_into_a_decimal_column(trino_settings, trino_catalog,
                                                         trino_schema, tr, tmp_path):
    """A DECIMAL column of a table made beforehand gets every digit of a number. Each number
    was sent as CAST('<the float's text>' AS DOUBLE PRECISION): 1234567890123456.78 is
    1234567890123456.8 as a float."""
    tr('CREATE TABLE items (id BIGINT, price DECIMAL(18, 2), rate DOUBLE)')
    schema = dict(type='SCHEMA', stream='items', key_properties=['id'],
                  replication_method='FULL_TABLE', schema={'properties': {
                      'id': {'type': ['integer']},
                      'price': {'type': ['null', 'number']},
                      'rate': {'type': ['null', 'number']},
                  }})
    records = [
        '{"id": 1, "price": 1234567890123456.78, "rate": 0.1}',
        '{"id": 2, "price": 9999999999999999.99, "rate": 1234567890123456.78}',
        '{"id": 3, "price": -0.07, "rate": null}',
        '{"id": 4, "price": 0.075, "rate": 1e300}',
        '{"id": 5, "price": null, "rate": 2}',
    ]
    # Records as text: json.dumps would write each number through a float.
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(
        [json.dumps(schema)]
        + [f'{{"type": "RECORD", "stream": "items", "record": {r}}}' for r in records]
    ) + '\n')
    config = json.dumps(dict(
        catalog=trino_catalog, connector=CONNECTORS[trino_catalog],
        host=trino_settings['host'], port=trino_settings['port'],
        username=trino_settings['user'], schema=trino_schema, table='items',
    ))
    from integration_tests.postgres.test_integrations import singer_binary

    result = subprocess.run(
        [str(singer_binary()), 'singer', 'destination', 'trino', '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=300,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]

    assert tr('SELECT id, CAST(price AS VARCHAR), rate FROM items ORDER BY id') == [
        [1, '1234567890123456.78', 0.1],
        [2, '9999999999999999.99', 1234567890123456.8],
        [3, '-0.07', None],
        # Trino's cast rounds half up past the scale.
        [4, '0.08', 1e300],
        [5, None, 2.0],
    ]
