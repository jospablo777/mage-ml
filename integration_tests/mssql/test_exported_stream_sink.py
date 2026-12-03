"""
An exported stream that writes to SQL Server (Babelfish) with MageML's SQL Server sink
settings (an io_config.yaml profile and config.table_name), on the engine: the SQL Server
destination's writer makes the table from the messages' values, adds a column for a new
field, and upserts with unique_conflict_method UPDATE. MageML's Python sink cannot run on
Babelfish (SQLAlchemy reads catalog objects Babelfish lacks), so the values are checked as
the messages have them.
"""
import json
import textwrap

from integration_tests.mysql.test_exported_stream_sink import run_engine

MESSAGES = [
    {'Event ID': 1, 'price': 0.1, 'city': 'Zürich 🚀', 'quote': "it's \\ fine",
     'attrs': {'n': 1, 'tags': ['a']}, 'ok': True, 'count': 7},
    {'Event ID': 2, 'price': 2.5, 'city': None, 'quote': '', 'attrs': None, 'ok': False,
     'count': None},
]


def environment(mssql_settings, schema):
    return dict(MAGE_TEST_MSSQL_PORT=str(mssql_settings['port']),
                MAGE_TEST_MSSQL_PASSWORD=mssql_settings['password'],
                MAGE_TEST_MSSQL_SCHEMA=schema)


def columns(connection, schema, table):
    with connection.cursor() as cursor:
        cursor.execute(
            'SELECT column_name, data_type FROM information_schema.columns '
            'WHERE table_schema = %s AND table_name = %s ORDER BY column_name',
            (schema, table),
        )
        return dict(cursor.fetchall())


def rows(connection, schema, table, order='event_id'):
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT * FROM {schema}.{table} ORDER BY {order}')
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def test_the_engine_writes_the_messages_as_rows(mage_project, tmp_path, mssql_settings,
                                                mssql_schema):
    schema, connection = mssql_schema
    sink = 'connector_type: mssql\nprofile: mssql\nconfig:\n  table_name: events\n'
    env = environment(mssql_settings, schema)
    assert run_engine(mage_project, tmp_path, sink, [MESSAGES], env) == [200]
    assert columns(connection, schema, 'events') == {
        '_count': 'bigint', '_quote': 'nvarchar', 'attrs': 'nvarchar', 'city': 'nvarchar',
        'event_id': 'bigint', 'ok': 'bit', 'price': 'float',
    }
    found = rows(connection, schema, 'events')
    assert [(r['event_id'], r['price'], r['city'], r['_quote'], r['ok'], r['_count'])
            for r in found] == [(1, 0.1, 'Zürich 🚀', "it's \\ fine", True, 7),
                                (2, 2.5, None, '', False, None)]
    assert json.loads(found[0]['attrs']) == {'n': 1, 'tags': ['a']}


def test_upserts_and_new_columns(mage_project, tmp_path, mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    sink = textwrap.dedent('''\
        connector_type: mssql
        profile: mssql
        config:
          table_name: upserted
          unique_constraints: [Event ID]
          unique_conflict_method: UPDATE
    ''')
    statuses = run_engine(mage_project, tmp_path, sink, [
        [{'Event ID': 1, 'name': 'first', 'amount': 2},
         {'Event ID': 2, 'name': 'second', 'amount': None}],
        [{'Event ID': 1, 'name': 'updated', 'amount': 5, 'note': 'a new column',
          'at': '2026-01-02T03:04:05+00:00'},
         {'Event ID': 3, 'name': 'third', 'amount': 7}],
    ], environment(mssql_settings, schema))
    assert statuses == [200, 200]
    types = columns(connection, schema, 'upserted')
    assert types['event_id'] == 'bigint' and types['amount'] == 'bigint'
    assert types['_name'] == 'nvarchar' and types['note'] == 'nvarchar'
    found = rows(connection, schema, 'upserted')
    assert [(r['event_id'], r['_name'], r['amount'], r['note']) for r in found] == [
        (1, 'updated', 5, 'a new column'), (2, 'second', None, None), (3, 'third', 7, None),
    ]
    assert found[0]['_at'] == '2026-01-02T03:04:05+00:00'
