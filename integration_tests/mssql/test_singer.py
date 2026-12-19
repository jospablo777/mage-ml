"""
The SQL Server Singer source and destination on the engine (`mage-service singer source
mssql`, `... destination mssql`), against Babelfish for PostgreSQL, which speaks SQL Server's
protocol. The Python programs needed Microsoft's ODBC driver, which MageML does not install,
so there is no recorded output to compare: these tests check the values themselves.
"""
import datetime as dt
import json
import subprocess

import pytest

from integration_tests.postgres.test_integrations import singer_binary


def settings(mssql_settings, schema, **extra):
    return dict(host=mssql_settings['host'], port=mssql_settings['port'],
                database=mssql_settings['database'], username=mssql_settings['user'],
                password=mssql_settings['password'], schema=schema, encrypt=False, **extra)


def run(role, config, arguments, input_text=None, timeout=300):
    return subprocess.run([str(singer_binary()), 'singer', role, 'mssql', '--config_json',
                           json.dumps(config), *map(str, arguments)],
                          capture_output=True, text=True, timeout=timeout, input=input_text)


def execute(connection, *statements):
    with connection.cursor() as cursor:
        for statement in statements:
            cursor.execute(statement)


def rows(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return [tuple(r) for r in cursor.fetchall()]


def catalog_of(config, tables, tmp_path, **stream):
    found = run('source', config, ['--discover', '--selected_streams_json', json.dumps(tables)])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        entry.update(stream)
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    return catalog, path


def records(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line)['record'] for line in result.stdout.splitlines()
            if line.startswith('{"type": "RECORD"')]


ORDERS = '''CREATE TABLE {schema}.orders (
    id BIGINT PRIMARY KEY, flag BIT, f FLOAT, r REAL, amount DECIMAL(20, 4), m MONEY,
    name NVARCHAR(100), code CHAR(5), note NTEXT, at DATETIME2(6), zoned DATETIMEOFFSET(6),
    day DATE, tm TIME, u UNIQUEIDENTIFIER, bin VARBINARY(10), old DATETIME, small SMALLINT
)'''


def fill(connection, schema):
    execute(
        connection, ORDERS.format(schema=schema),
        f"""INSERT INTO {schema}.orders VALUES
        (1, 1, 1.5, 1.25, 12.3456, 3.25, N'zürich ñ', 'ab', N'{'x' * 5000}',
         '2024-01-02T03:04:05.123456', '2024-01-02T03:04:05.5+02:00', '2024-01-02',
         '03:04:05.25', 'A1B2C3D4-0000-0000-0000-000000000001', 0x00FF,
         '2024-01-02T03:04:05', -7),
        (2, 0, NULL, NULL, -0.05, NULL, NULL, NULL, NULL, '2024-02-01T00:00:00', NULL, NULL,
         NULL, NULL, NULL, NULL, NULL),
        (3, NULL, 2.0, NULL, 1, NULL, N'it''s', NULL, NULL, '2024-03-01T00:00:00', NULL, NULL,
         NULL, NULL, NULL, NULL, NULL)""",
    )


def test_the_source_types_and_reads_every_value(mssql_settings, mssql_schema, tmp_path):
    schema, connection = mssql_schema
    fill(connection, schema)
    config = settings(mssql_settings, schema)
    catalog, path = catalog_of(config, ['orders'], tmp_path)
    [entry] = catalog['streams']
    properties = entry['schema']['properties']
    assert list(properties) == ['id', 'flag', 'f', 'r', 'amount', 'm', 'name', 'code', 'note',
                                'at', 'zoned', 'day', 'tm', 'u', 'bin', 'old', 'small']
    assert properties['id']['type'] == ['integer']
    assert properties['flag']['type'] == ['null', 'boolean']
    assert properties['m']['type'] == ['null', 'number']
    # DECIMAL(20, 4): an exact column (L-206), with its scale (L-230).
    assert properties['amount'] == {
        'multipleOf': 0.0001, 'format': 'decimal', 'type': ['null', 'number']}
    assert properties['zoned'] == {'format': 'date-time', 'type': ['null', 'string']}
    assert entry['key_properties'] == ['id']
    got = records(run('source', config, ['--catalog', path]))
    assert got[0] == {
        'id': 1, 'flag': True, 'f': 1.5, 'r': 1.25, 'amount': 12.3456, 'm': 3.25,
        'name': 'zürich ñ', 'code': 'ab   ', 'note': 'x' * 5000,
        'at': '2024-01-02T03:04:05.123456', 'zoned': '2024-01-02T03:04:05.500000+02:00',
        'day': '2024-01-02', 'tm': '03:04:05.250000',
        'u': 'A1B2C3D4-0000-0000-0000-000000000001', 'bin': '\\x00ff',
        'old': '2024-01-02T03:04:05', 'small': -7,
    }
    assert [r['id'] for r in got] == [1, 2, 3]
    assert got[1]['amount'] == -0.05 and got[1]['f'] is None
    # Exact decimals: their scale's digits, as text in the line.
    lines = run('source', config, ['--catalog', path]).stdout
    assert '"amount": 12.3456' in lines and '"amount": 1.0000' in lines
    assert '"m": 3.2500' in lines


def test_incremental_reads_and_pages(mssql_settings, mssql_schema, tmp_path):
    schema, connection = mssql_schema
    fill(connection, schema)
    config = settings(mssql_settings, schema)
    _, path = catalog_of(config, ['orders'], tmp_path, replication_method='INCREMENTAL',
                         replication_key='at', bookmark_properties=['at'])
    state = tmp_path / 'state.json'
    state.write_text(json.dumps({'bookmarks': {'orders': {'at': '2024-02-01T00:00:00'}}}))
    got = records(run('source', config, ['--catalog', path, '--state', state]))
    assert [r['id'] for r in got] == [2, 3]
    paged = records(run('source', config, ['--catalog', path, '--query_json',
                                           json.dumps({'_limit': 1, '_offset': 1})]))
    assert [r['id'] for r in paged] == [2]
    counted = run('source', config, ['--catalog', path, '--count_records',
                                     '--selected_streams_json', '["orders"]'])
    assert counted.returncode == 0, counted.stderr[-2000:]
    assert '"count": 3' in counted.stdout


def test_tls_is_the_default(mssql_settings, mssql_schema):
    """As the Python programs' ENCRYPT=yes: TLS, the certificate trusted unless asked to be
    checked (the compose server's is self-signed)."""
    schema, _ = mssql_schema
    config = settings(mssql_settings, schema)
    del config['encrypt']
    connected = run('source', config, ['--test_connection'])
    assert connected.returncode == 0, connected.stdout[-2000:] + connected.stderr[-2000:]
    checked = run('source', dict(config, trust_server_certificate=False), ['--test_connection'])
    assert checked.returncode != 0
    assert 'certificate' in checked.stdout + checked.stderr


def test_the_connection_test(mssql_settings, mssql_schema):
    schema, _ = mssql_schema
    assert run('source', settings(mssql_settings, schema), ['--test_connection']).returncode == 0
    wrong = run('source', dict(settings(mssql_settings, schema), password='wrong'),
                ['--test_connection'])
    assert wrong.returncode != 0
    assert 'SQL Server' in wrong.stdout + wrong.stderr


# `name`, `at` and `select` are reserved words: written `_name`, `_at`, `_select`, as the
# Python program wrote them.
def lines(records, schema=None, **schema_message):
    schema = schema or {'properties': {
        'id': {'type': ['integer']}, 'n': {'type': ['null', 'number']},
        'ok': {'type': ['null', 'boolean']}, 'name': {'type': ['null', 'string']},
        'at': {'type': ['null', 'string'], 'format': 'date-time'},
        'doc': {'type': ['null', 'object']},
        'tags': {'type': ['null', 'array'], 'items': {'type': 'string'}},
        'Select': {'type': ['null', 'string']},
    }}
    out = [dict(type='SCHEMA', stream='items', schema=schema, key_properties=['id'],
                replication_method='FULL_TABLE', **schema_message)]
    out += [dict(type='RECORD', stream='items', record=r) for r in records]
    out.append(dict(type='STATE', value={'bookmarks': {'items': {'id': len(records)}}}))
    return '\n'.join(json.dumps(m) for m in out) + '\n'


RECORDS = [
    dict(id=1, n=12.5, ok=True, name='zürich ñ ' + 'y' * 300, at='2024-01-02T03:04:05.5+02:00',
         doc={'k': [1, 'x']}, tags=['a', 'b'], Select='kept'),
    dict(id=2, n=None, ok=False, name="it's", at=None, doc=None, tags=None, Select=None),
]


def write(mssql_settings, schema, text, **extra):
    config = dict(settings(mssql_settings, schema), table='items', **extra)
    result = run('destination', config, [], input_text=text)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return result


def test_the_destination_keeps_every_value(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    write(mssql_settings, schema, lines(RECORDS))
    columns = rows(connection, (
        'SELECT column_name, data_type FROM information_schema.columns '
        f"WHERE table_schema = '{schema}' AND table_name = 'items' ORDER BY ordinal_position"))
    assert columns[:8] == [('id', 'bigint'), ('n', 'float'), ('ok', 'bit'),
                           ('_name', 'nvarchar'), ('_at', 'datetimeoffset'),
                           ('doc', 'nvarchar'), ('tags', 'nvarchar'), ('_select', 'nvarchar')]
    got = rows(connection, f'SELECT id, n, ok, _name, _at, doc, tags, _select FROM {schema}.items '
                           'ORDER BY id')
    first = got[0]
    assert first[:4] == (1, 12.5, True, 'zürich ñ ' + 'y' * 300)
    # The same moment, with its offset.
    assert first[4] == dt.datetime(2024, 1, 2, 1, 4, 5, 500000, tzinfo=dt.timezone.utc)
    assert first[4].utcoffset() == dt.timedelta(hours=2)
    assert json.loads(first[5]) == {'k': [1, 'x']}
    assert json.loads(first[6]) == ['a', 'b']
    assert first[7] == 'kept'
    assert got[1][:4] == (2, None, False, "it's")


def test_more_than_a_thousand_rows_and_upserts(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    many = [dict(id=i, n=i / 4, name=f'r{i}') for i in range(2500)]
    write(mssql_settings, schema, lines(many))
    assert rows(connection, f'SELECT COUNT(*), SUM(id) FROM {schema}.items') == \
        [(2500, sum(range(2500)))]
    upsert = dict(unique_constraints=['id'], unique_conflict_method='UPDATE')
    changed = [dict(id=1, n=9.0, name='new'), dict(id=1, n=10.0, name='newer'),
               dict(id=5000, n=1.0, name='added')]
    write(mssql_settings, schema, lines(changed, **upsert))
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.items') == [(2501,)]
    assert rows(connection, f'SELECT n, _name FROM {schema}.items WHERE id IN (1, 5000) '
                            'ORDER BY id') == [(10.0, 'newer'), (1.0, 'added')]
    ignored = dict(unique_constraints=['id'], unique_conflict_method='IGNORE')
    write(mssql_settings, schema, lines([dict(id=1, name='ignored')], **ignored))
    assert rows(connection, f'SELECT _name FROM {schema}.items WHERE id = 1') == [('newer',)]


def test_new_columns_and_truncate(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    write(mssql_settings, schema, lines(RECORDS[:1]))
    wider = {'properties': {'id': {'type': ['integer']},
                            'extra': {'type': ['null', 'integer']}}}
    write(mssql_settings, schema, lines([dict(id=3, extra=7)], wider))
    assert rows(connection, f'SELECT id, extra FROM {schema}.items ORDER BY id') == \
        [(1, None), (3, 7)]
    config = dict(settings(mssql_settings, schema), table='items')
    truncated = run('destination', config, ['--truncate_table'], input_text=lines([]))
    assert truncated.returncode == 0, truncated.stderr[-2000:]
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.items') == [(0,)]


def test_a_failed_batch_leaves_nothing(mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    write(mssql_settings, schema, lines(RECORDS[:1]))
    bad = [dict(id=10, name='ok'), dict(id=11, at='not a date')]
    config = dict(settings(mssql_settings, schema), table='items')
    result = run('destination', config, [], input_text=lines(bad))
    assert result.returncode != 0
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.items') == [(1,)]


def test_tables_made_before_keep_their_types(mssql_settings, mssql_schema):
    """Tables with types bulk load does not take (money, datetime) are written by INSERT
    statements, their own types kept; an identity column is filled by the server."""
    schema, connection = mssql_schema
    execute(connection,
            f'CREATE TABLE {schema}.items (id BIGINT PRIMARY KEY, n MONEY, _at DATETIME)',
            f'CREATE TABLE {schema}.counted (row_id INT IDENTITY(1, 1), id BIGINT, n FLOAT)')
    plain = {'properties': {'id': {'type': ['integer']}, 'n': {'type': ['null', 'number']},
                            'at': {'type': ['null', 'string'], 'format': 'date-time'}}}
    write(mssql_settings, schema,
          lines([dict(id=1, n=2.5, at='2024-01-02T03:04:05'), dict(id=2)], plain))
    assert rows(connection, f'SELECT id, n, _at FROM {schema}.items ORDER BY id') == [
        (1, __import__('decimal').Decimal('2.5000'), dt.datetime(2024, 1, 2, 3, 4, 5)),
        (2, None, None)]
    counted = {'properties': {'id': {'type': ['integer']}, 'n': {'type': ['null', 'number']}}}
    config = dict(settings(mssql_settings, schema), table='counted')
    result = run('destination', config, [], input_text=lines(
        [dict(id=7, n=1.5), dict(id=8, n=None)], counted))
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    assert rows(connection, f'SELECT row_id, id, n FROM {schema}.counted ORDER BY row_id') == \
        [(1, 7, 1.5), (2, 8, None)]


def test_decimal_columns_keep_their_values(mssql_settings, mssql_schema):
    """Babelfish reads a bulk-loaded decimal's magnitude as 16 bytes whatever its length:
    decimals there are written by INSERT statements, exact."""
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.items (id BIGINT PRIMARY KEY, '
                        'amount DECIMAL(10, 2), n FLOAT)')
    exact = {'properties': {'id': {'type': ['integer']},
                            'amount': {'type': ['null', 'number']},
                            'n': {'type': ['null', 'number']}}}
    write(mssql_settings, schema, lines([dict(id=1, amount=1.25, n=0.5),
                                         dict(id=2, amount=-10000000.01, n=None),
                                         dict(id=3, amount=None, n=2.0)], exact))
    decimal = __import__('decimal').Decimal
    assert rows(connection, f'SELECT id, amount, n FROM {schema}.items ORDER BY id') == [
        (1, decimal('1.25'), 0.5), (2, decimal('-10000000.01'), None), (3, None, 2.0)]


def test_numbers_keep_every_digit_into_a_decimal_column(mssql_settings, mssql_schema):
    """A DECIMAL column of a table made beforehand gets every digit of a number: records were
    read as 64-bit floats, so 1234567890123456.78 was stored as 1234567890123456.80 (L-226).
    Records as text: json.dumps would write each number through a float."""
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.items (id BIGINT PRIMARY KEY, '
                        'price DECIMAL(18, 2), rate FLOAT)')
    stream = dict(type='SCHEMA', stream='items', key_properties=['id'],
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
    text = '\n'.join(
        [json.dumps(stream)]
        + [f'{{"type": "RECORD", "stream": "items", "record": {r}}}' for r in records]
    ) + '\n'
    write(mssql_settings, schema, text)
    decimal = __import__('decimal').Decimal
    assert rows(connection, f'SELECT id, price, rate FROM {schema}.items ORDER BY id') == [
        (1, decimal('1234567890123456.78'), 0.1),
        (2, decimal('9999999999999999.99'), 1234567890123456.8),
        (3, decimal('-0.07'), None),
        # Rounded half away from zero past the scale, as SQL Server rounds.
        (4, decimal('0.08'), 1e300),
        (5, None, 2.0),
    ]


def test_identity_and_computed_columns_are_the_servers(mssql_settings, mssql_schema):
    """Bulk load names the stream's columns: the server fills the identity and computed
    columns. A stream with a value for the identity column fails and says why."""
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.items (row_id INT IDENTITY(1, 1), '
                        'id BIGINT, n FLOAT, twice AS (n * 2))')
    plain = {'properties': {'id': {'type': ['integer']}, 'n': {'type': ['null', 'number']}}}
    write(mssql_settings, schema, lines([dict(id=i, n=i / 2) for i in range(2500)], plain))
    assert rows(connection, f'SELECT COUNT(*), MIN(row_id), MAX(row_id), SUM(twice) '
                            f'FROM {schema}.items') == [(2500, 1, 2500, sum(range(2500)))]
    with_identity = {'properties': {'id': {'type': ['integer']},
                                    'row_id': {'type': ['integer']}}}
    config = dict(settings(mssql_settings, schema), table='items')
    result = run('destination', config, [],
                 input_text=lines([dict(id=1, row_id=7)], with_identity))
    assert result.returncode != 0
    output = result.stdout + result.stderr
    assert 'column row_id' in output and 'keep_identity' in output, output[-2000:]
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.items') == [(2500,)]
    # A computed column is refused by name too.
    with_computed = {'properties': {'id': {'type': ['integer']},
                                    'twice': {'type': ['null', 'number']}}}
    result = run('destination', config, [],
                 input_text=lines([dict(id=1, twice=2.0)], with_computed))
    assert result.returncode != 0
    assert 'column twice' in result.stdout + result.stderr


@pytest.mark.parametrize('key', [True, False], ids=['upsert', 'append'])
def test_keep_identity_writes_the_streams_ids(mssql_settings, mssql_schema, key):
    """keep_identity: the stream's values go into the identity column, by upsert (the
    stage keeps the identity property) and by append, by bulk load and by INSERT."""
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.items (row_id INT IDENTITY(1, 1) PRIMARY KEY, '
                        'id BIGINT, n FLOAT, twice AS (n * 2))')
    properties = {'row_id': {'type': ['integer']}, 'id': {'type': ['integer']},
                  'n': {'type': ['null', 'number']}}
    records = [dict(row_id=100 + i, id=i, n=i / 2) for i in range(1500)]
    upsert = dict(unique_constraints=['id'], unique_conflict_method='UPDATE') if key else {}
    write(mssql_settings, schema, lines(records, {'properties': properties}, **upsert),
          keep_identity=True)
    assert rows(connection, f'SELECT COUNT(*), MIN(row_id), MAX(row_id), SUM(twice) '
                            f'FROM {schema}.items') == [(1500, 100, 1599, sum(range(1500)))]
    if key:
        # Again with new values: rows matched by id are updated, the identity kept.
        changed = [dict(r, n=r['n'] + 1) for r in records]
        write(mssql_settings, schema, lines(changed, {'properties': properties}, **upsert),
              keep_identity=True)
        assert rows(connection, f'SELECT COUNT(*), MIN(row_id), MAX(row_id), SUM(n) '
                                f'FROM {schema}.items') == [
            (1500, 100, 1599, sum(r['n'] for r in changed))]
    # The server numbers its own rows after the stream's.
    execute(connection, f'INSERT INTO {schema}.items (id, n) VALUES (-1, 0)')
    assert rows(connection, f'SELECT row_id FROM {schema}.items WHERE id = -1') == [(1600,)]


VARIANTS = [
    ('i', 'INT', '42'),
    ('big', 'BIGINT', '9223372036854775807'),
    ('d', 'DECIMAL(12, 3)', '1.500'),
    ('m', 'MONEY', '12.3456'),
    ('s', 'NVARCHAR(20)', "N'héllo'"),
    ('dt', 'DATETIME2(7)', "'2026-01-02T03:04:05.1234567'"),
    ('dto', 'DATETIMEOFFSET(7)', "'2026-01-02T03:04:05.5+02:00'"),
    ('da', 'DATE', "'2026-01-02'"),
    ('t', 'TIME(7)', "'13:14:15.25'"),
    ('b', 'BIT', '1'),
    ('f', 'FLOAT', '2.5'),
    ('vb', 'VARBINARY(4)', '0x0102'),
    ('u', 'UNIQUEIDENTIFIER', "'6F9619FF-8B86-D011-B42D-00C04FC964FF'"),
]


def test_sql_variant_columns_are_read_as_their_values(mssql_settings, mssql_schema, tmp_path):
    """A sql_variant column is any value (`{}`, a JSON column in the destinations), each
    value read as a column of its base type reads it (SINGER_GAPS D1; tiberius panicked on
    it, and pyodbc failed)."""
    schema, connection = mssql_schema
    execute(connection,
            f'CREATE TABLE {schema}.variants (id INT PRIMARY KEY, v SQL_VARIANT)',
            f'CREATE TABLE {schema}.typed (id INT PRIMARY KEY, '
            + ', '.join(f'{name} {kind}' for name, kind, _ in VARIANTS) + ')',
            f'INSERT INTO {schema}.typed VALUES (1, '
            + ', '.join(value for _, _, value in VARIANTS) + ')',
            f'INSERT INTO {schema}.variants VALUES (0, NULL)')
    for number, (_, kind, value) in enumerate(VARIANTS, 1):
        execute(connection,
                f'INSERT INTO {schema}.variants VALUES ({number}, CAST({value} AS {kind}))')
    config = settings(mssql_settings, schema)
    catalog, path = catalog_of(config, ['variants', 'typed'], tmp_path)
    variants = next(e for e in catalog['streams'] if e['tap_stream_id'] == 'variants')
    assert variants['schema']['properties']['v'] == {}
    result = run('source', config, ['--catalog', path])
    found = records(result)
    typed = next(r for r in found if 'i' in r)
    by_id = {r['id']: r['v'] for r in found if 'v' in r}
    assert by_id[0] is None
    for number, (name, _, _) in enumerate(VARIANTS, 1):
        assert by_id[number] == typed[name], name
    # Decimals keep their digits.
    assert '"v": 1.500}' in result.stdout and '"v": 12.3456}' in result.stdout
