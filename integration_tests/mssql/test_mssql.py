"""
SQL Server through pymssql (FreeTDS, no ODBC driver), on Babelfish for PostgreSQL, which
speaks SQL Server's protocol: SQL blocks run by Mage and by an exported service leave the
same tables. Babelfish lacks catalog objects SQLAlchemy reads when it connects
(sys.system_views, fn_listextendedproperty), so frames written with pandas' to_sql are
tested with a stand-in (mage_ai/tests/pipeline_services/test_mssql_sql.py); these
pipelines run SQL on SQL only.
"""
import pytest

from integration_tests.exported_services import run_exported
from integration_tests.mage_runner import execute_pipeline
from integration_tests.postgres.test_sql_block_matrix import build, error_of, output

MSSQL = dict(data_provider='sqlserver', data_provider_profile='mssql')

ORDERS = '''SELECT * FROM (VALUES
    (1, 'north', 10.50, 'Zürich'),
    (2, 'south', 5.25, 'São Paulo'),
    (3, 'north', 2.25, NULL),
    (4, 'east', 7.00, 'Bern')
) AS orders(id, region, amount, city)'''
TOTALS = '''SELECT region, SUM(amount) AS total, COUNT(*) AS orders
FROM {{ df_1 }}
GROUP BY region'''
BIG = 'SELECT region, total FROM {{ df_1 }} WHERE total > 7'


@pytest.fixture
def loader(mssql_settings):
    from mage_ai.io.mssql import MSSQL as Loader

    with Loader(**mssql_settings, verbose=False) as connected:
        yield connected


def rows(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return [tuple(r) for r in cursor.fetchall()]


def pipeline_of_sql_blocks(project):
    return build(project, [
        dict(uuid='orders', type='data_loader', language='sql',
             config=dict(MSSQL, export_write_policy='replace'), code=ORDERS),
        dict(uuid='totals', type='transformer', language='sql', upstream=['orders'],
             config=dict(MSSQL, export_write_policy='replace'), code=TOTALS),
        dict(uuid='big', type='data_exporter', language='sql', upstream=['totals'],
             config=dict(MSSQL, data_provider_table='big_regions',
                         export_write_policy='replace'), code=BIG),
    ])


def snapshot(connection, schema):
    tables = [t for (t,) in rows(connection, (
        'SELECT table_name FROM information_schema.tables '
        f"WHERE table_schema = '{schema}' ORDER BY table_name"
    ))]
    return {t: sorted(rows(connection, f'SELECT * FROM {schema}.{t}'), key=repr) for t in tables}


def test_a_query_is_written_to_a_table_and_read_back(mssql_schema, loader):
    # The loader closes first: its open transaction holds locks the schema's drop waits on.
    schema, connection = mssql_schema
    loader.export(None, schema, 'orders', query_string=ORDERS, if_exists='replace',
                  drop_table_on_replace=True)
    loader.export(None, schema, 'orders', query_string=ORDERS, if_exists='append')

    frame = loader.load(f'SELECT TOP 3 * FROM {schema}.orders ORDER BY id', verbose=False)

    assert frame['id'].tolist() == [1, 1, 2]
    assert list(frame['city'][:3]) == ['Zürich', 'Zürich', 'São Paulo']
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.orders') == [(8,)]


def test_raw_sql_reads_with_top(mage_project, mssql_schema):
    schema, connection = mssql_schema
    pipeline = build(mage_project, [
        dict(uuid='raw', type='data_loader', language='sql',
             config=dict(MSSQL, use_raw_sql=True, limit=2),
             code=f'SELECT * INTO {schema}.raw_orders FROM ({ORDERS}) AS o;'),
    ])
    run = execute_pipeline(pipeline)
    assert run.status.value == 'completed', error_of(run)
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.raw_orders') == [(4,)]


def test_sql_blocks_run_by_mage_and_by_a_service_leave_the_same_tables(
    mage_project, mssql_schema, tmp_path,
):
    schema, connection = mssql_schema
    pipeline = pipeline_of_sql_blocks(mage_project)

    run = execute_pipeline(pipeline)
    assert run.status.value == 'completed', error_of(run)
    totals = output(pipeline, run, 'totals')
    assert sorted(zip(totals['region'], totals['orders'])) == [
        ('east', 1), ('north', 2), ('south', 1),
    ]
    expected = snapshot(connection, schema)
    assert [(r, float(t)) for r, t in expected['big_regions']] == [('north', 12.75)]
    for table in expected:
        with connection.cursor() as cursor:
            cursor.execute(f'DROP TABLE {schema}.{table}')

    run_exported(mage_project, pipeline, tmp_path)

    assert snapshot(connection, schema) == expected


def test_a_frame_written_without_sqlalchemy_keeps_its_values(loader, mssql_schema):
    """export(fast_execute=False), the path that works on Babelfish: text is not cut at 255
    characters, numbers keep their fractions, a unique key's text column can be indexed."""
    import decimal

    import pandas as pd

    schema, connection = mssql_schema
    frame = pd.DataFrame({
        'id': [1, 2], 'amount': [2.5, 0.125], 'label': ['x' * 300, 'Zürich ñ'],
        'flag': [True, False], 'code': ['a', 'b'],
        'exact': [decimal.Decimal('1.25'), decimal.Decimal('0.001')],
    })
    loader.export(frame, schema_name=schema, table_name='kept', if_exists='replace',
                  fast_execute=False, unique_constraints=['code'])
    assert rows(connection, f'SELECT id, amount, LEN(label), RIGHT(label, 8), flag, code, exact '
                            f'FROM {schema}.kept ORDER BY id') == [
        (1, 2.5, 300, 'xxxxxxxx', True, 'a', decimal.Decimal('1.250')),
        (2, 0.125, 8, 'Zürich ñ', False, 'b', decimal.Decimal('0.001')),
    ]


def test_exports_go_through_the_rust_client(loader, mssql_schema):
    """The default export (no SQLAlchemy, which cannot connect to Babelfish): replace,
    append and fail; a replace that fails leaves the table's rows as they were."""
    import pandas as pd
    import pytest

    schema, connection = mssql_schema
    frame = pd.DataFrame({'id': [1, 2], 'Amount': [2.5, None], 'note': ['é' * 400, None],
                          'doc': [{'a': [1]}, None], 'at': pd.to_datetime(['2024-01-02', None])})
    loader.export(frame, schema_name=schema, table_name='native')
    loader.export(frame.assign(id=[3, 4]), schema_name=schema, table_name='native',
                  if_exists='append')
    assert rows(connection, f'SELECT id, amount, LEN(note), doc, _at FROM {schema}.native '
                            'ORDER BY id') == [
        (1, 2.5, 400, '{"a": [1]}', __import__('datetime').datetime(2024, 1, 2)),
        (2, None, None, None, None),
        (3, 2.5, 400, '{"a": [1]}', __import__('datetime').datetime(2024, 1, 2)),
        (4, None, None, None, None),
    ]
    with pytest.raises(ValueError, match='already exists'):
        loader.export(frame, schema_name=schema, table_name='native', if_exists='fail')
    # Rows the new table refuses (a repeated unique key) after its DROP and CREATE: nothing
    # of the replace is kept.
    repeated = pd.DataFrame({'id': [1, 2], 'code': ['a', 'a']})
    with pytest.raises(RuntimeError, match='duplicate key'):
        loader.export(repeated, schema_name=schema, table_name='native',
                      unique_constraints=['code'])
    assert rows(connection, f'SELECT COUNT(*) FROM {schema}.native') == [(4,)]
    assert rows(connection, 'SELECT COUNT(*) FROM information_schema.columns '
                            f"WHERE table_schema = '{schema}' AND table_name = 'native' "
                            "AND column_name = 'code'") == [(0,)]
