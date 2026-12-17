"""
The ClickHouse Singer destination against ClickHouse 25.8, run as a program the way Mage
runs it, on Singer messages. The bugs named were the Python program's, fixed there and
kept fixed on the engine.
"""
import datetime as dt
import json
import subprocess

from integration_tests.exported_services import stream_service_binary


def destination():
    return [str(stream_service_binary()), 'singer', 'destination', 'clickhouse',
            '--log_to_stdout', '1']

SCHEMA = {
    'type': 'SCHEMA',
    'stream': 'orders',
    'key_properties': ['id'],
    'schema': {'properties': {
        'id': {'type': ['integer']},
        'big': {'type': ['null', 'integer']},
        'price': {'type': ['null', 'number']},
        'text': {'type': ['null', 'string']},
        'flag': {'type': ['null', 'boolean']},
        'at': {'type': ['null', 'string'], 'format': 'date-time'},
        'day': {'type': ['null', 'string'], 'format': 'date'},
    }},
}
RECORDS = [
    {'id': 1, 'big': 2**53 + 1, 'price': 1.5, 'text': 'ñ "q"', 'flag': True,
     'at': '2024-01-01T12:00:00.123456+00:00', 'day': '2024-02-29'},
    {'id': 2, 'big': None, 'price': None, 'text': None, 'flag': None, 'at': None, 'day': None},
]


def run_destination(clickhouse_settings, database, tmp_path, messages):
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in messages) + '\n')
    settings = clickhouse_settings
    config = json.dumps(dict(
        sqlalchemy_url=(
            f"clickhouse+http://{settings['username']}:{settings['password']}"
            f"@{settings['host']}:{settings['port']}/{database}"
        ),
        table_name='orders',
    ))
    result = subprocess.run(
        [*destination(), '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=180,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    return result


def column_types(ch, table):
    return dict(ch.query(
        'SELECT name, type FROM system.columns WHERE database = currentDatabase() '
        'AND table = {table:String}',
        parameters=dict(table=table),
    ).result_rows)


def test_records_reach_the_table(clickhouse_settings, clickhouse_database, ch, tmp_path):
    """
    The destination failed on its first SCHEMA message, since SQLAlchemy 2 removed
    MetaData's bind. Once it ran, integers were Int32, which wrapped 2**53 + 1 to 1, NULL
    became 0, '' or 1970-01-01 in columns that were not Nullable, and date-times lost
    their microseconds.
    """
    messages = [SCHEMA] + [{'type': 'RECORD', 'stream': 'orders', 'record': r} for r in RECORDS]

    run_destination(clickhouse_settings, clickhouse_database, tmp_path, messages)

    rows = ch.query(
        'SELECT id, big, price, text, flag, at, day FROM orders ORDER BY id',
    ).result_rows
    assert rows == [
        (1, 2**53 + 1, 1.5, 'ñ "q"', True, dt.datetime(2024, 1, 1, 12, 0, 0, 123456),
         dt.date(2024, 2, 29)),
        (2, None, None, None, None, None, None),
    ]
    assert column_types(ch, 'orders') == {
        'id': 'Int64', 'big': 'Nullable(Int64)', 'price': 'Nullable(Float64)',
        'text': 'Nullable(String)', 'flag': 'Nullable(Bool)',
        'at': "Nullable(DateTime64(6, 'UTC'))", 'day': 'Nullable(Date32)',
    }


def test_appends_to_the_table(clickhouse_settings, clickhouse_database, ch, tmp_path):
    messages = [SCHEMA] + [{'type': 'RECORD', 'stream': 'orders', 'record': r} for r in RECORDS]

    run_destination(clickhouse_settings, clickhouse_database, tmp_path, messages)
    run_destination(clickhouse_settings, clickhouse_database, tmp_path, messages)

    assert ch.query('SELECT count() FROM orders').result_rows == [(4,)]


def test_times_fields_outside_the_schema_and_partial_dates(clickhouse_settings,
                                                          clickhouse_database, ch, tmp_path):
    """A field the schema does not list failed the sync with a KeyError; a time became
    today's date at that time, and a month without its day took today's day."""
    schema = {
        'type': 'SCHEMA', 'stream': 'orders', 'key_properties': ['id'],
        'schema': {'properties': {
            'id': {'type': ['integer']},
            'opens': {'type': ['null', 'string'], 'format': 'time'},
            'month': {'type': ['null', 'string'], 'format': 'date'},
        }},
    }
    record = {'type': 'RECORD', 'stream': 'orders',
              'record': {'id': 1, 'opens': '10:30:00', 'month': '2024-05', 'extra': 'x'}}

    run_destination(clickhouse_settings, clickhouse_database, tmp_path, [schema, record])

    assert ch.query('SELECT id, opens, month FROM orders').result_rows == [
        (1, '10:30:00', dt.date(2024, 5, 1)),
    ]


def test_records_without_some_fields_and_a_stream_with_a_schema(clickhouse_settings,
                                                                 clickhouse_database, ch,
                                                                 tmp_path):
    """A record without a field the schema lists failed its batch (SQLAlchemy needs every
    key in every row, I-675); a stream named <schema>-<table> wrote into <schema>.<table>,
    a database that is not there (I-676)."""
    schema = {
        'type': 'SCHEMA', 'stream': 'shop-orders', 'key_properties': ['id'],
        'schema': {'properties': {'id': {'type': ['integer']},
                                  'note': {'type': ['null', 'string']}}},
    }
    records = [{'type': 'RECORD', 'stream': 'shop-orders', 'record': {'id': 1, 'note': 'a'}},
               {'type': 'RECORD', 'stream': 'shop-orders', 'record': {'id': 2}}]
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in [schema, *records]) + '\n')
    settings = clickhouse_settings
    config = json.dumps(dict(sqlalchemy_url=(
        f"clickhouse+http://{settings['username']}:{settings['password']}"
        f"@{settings['host']}:{settings['port']}/{clickhouse_database}")))
    result = subprocess.run(
        [*destination(), '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=180,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    assert ch.query('SELECT id, note FROM orders ORDER BY id').result_rows == [
        (1, 'a'), (2, None)]


def test_a_key_column_that_allows_null(clickhouse_settings, clickhouse_database, ch, tmp_path):
    """ClickHouse refused a Nullable column in the sorting key, so the table was never
    made and the sync failed (I-677)."""
    schema = {'type': 'SCHEMA', 'stream': 'keyed', 'key_properties': ['id'],
              'schema': {'properties': {'id': {'type': ['null', 'integer']}}}}
    records = [{'type': 'RECORD', 'stream': 'keyed', 'record': {'id': 1}},
               {'type': 'RECORD', 'stream': 'keyed', 'record': {'id': None}}]
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(json.dumps(m) for m in [schema, *records]) + '\n')
    settings = clickhouse_settings
    config = json.dumps(dict(sqlalchemy_url=(
        f"clickhouse+http://{settings['username']}:{settings['password']}"
        f"@{settings['host']}:{settings['port']}/{clickhouse_database}")))
    result = subprocess.run(
        [*destination(), '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=180,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    assert sorted(ch.query('SELECT id FROM keyed').result_rows,
                  key=lambda r: (r[0] is None, r[0])) == [(1,), (None,)]


def test_numbers_keep_every_digit_into_a_decimal_column(clickhouse_settings,
                                                         clickhouse_database, ch, tmp_path):
    """A Decimal column of a table made beforehand gets every digit of a number: the
    destination read numbers through a 64-bit float, so 1234567890123456.78 was written as
    .80 and 9999999999999999.99 as 10000000000000000, out of range for Decimal(18, 2)."""
    ch.command(
        'CREATE TABLE orders (id Int64, price Nullable(Decimal(18, 2)), '
        'rate Nullable(Float64)) ENGINE = MergeTree ORDER BY id'
    )
    schema = {'type': 'SCHEMA', 'stream': 'orders', 'key_properties': ['id'],
              'schema': {'properties': {
                  'id': {'type': ['integer']},
                  'price': {'type': ['null', 'number']},
                  'rate': {'type': ['null', 'number']},
              }}}
    lines = [
        json.dumps(schema),
        '{"type": "RECORD", "stream": "orders", "record": '
        '{"id": 1, "price": 1234567890123456.78, "rate": 0.1}}',
        '{"type": "RECORD", "stream": "orders", "record": '
        '{"id": 2, "price": 9999999999999999.99, "rate": 1234567890123456.78}}',
        '{"type": "RECORD", "stream": "orders", "record": '
        '{"id": 3, "price": 0.07, "rate": null}}',
    ]
    input_path = tmp_path / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    settings = clickhouse_settings
    config = json.dumps(dict(
        sqlalchemy_url=(
            f"clickhouse+http://{settings['username']}:{settings['password']}"
            f"@{settings['host']}:{settings['port']}/{clickhouse_database}"
        ),
        table_name='orders',
    ))
    result = subprocess.run(
        [*destination(), '--config_json', config,
         '--input_file_path', str(input_path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=180,
    )
    assert result.returncode == 0, result.stderr[-3000:]

    rows = ch.query(
        'SELECT id, toString(price), rate FROM orders ORDER BY id',
    ).result_rows
    assert rows == [
        (1, '1234567890123456.78', 0.1),
        (2, '9999999999999999.99', 1234567890123456.8),
        (3, '0.07', None),
    ]
