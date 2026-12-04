"""
Rust blocks on SQL Server (mage::mssql, TDS without an ODBC driver), on Babelfish for
PostgreSQL, with the mssql profile of the test project: a Rust exporter writes a Python
block's frame, and a Rust loader reads it back into a Python block with the same values.
The block menus' templates do the same.
"""
import datetime as dt
import decimal
import uuid

import pytest

from integration_tests import rust_features
from integration_tests.mage_runner import execute_pipeline
from integration_tests.postgres.test_sql_block_matrix import build, error_of, output

PROFILE = dict(data_provider_profile='mssql')

FRAME = '''
import decimal

import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'id': pd.array([1, 2, 3], dtype='int64'),
        'count': pd.array([10, None, 2**62], dtype='Int64'),
        'amount': [0.5, None, 2.25],
        # Exact decimals: Babelfish takes them by INSERT, not bulk load.
        'exact': [decimal.Decimal('1.25'), None, decimal.Decimal('-10000000.01')],
        'label': pd.array(['a', None, 'é'], dtype='string'),
        'at': pd.to_datetime(
            ['2024-01-02 03:04:05.123456', '2024-06-01 00:00:00', None], format='ISO8601',
        ),
        # Microseconds in UTC: a DATETIMEOFFSET(6) column, whose bulk load SQL Server
        # refused until MageML patched its driver (vendor/tiberius/PATCHES.md).
        'at_utc': pd.to_datetime(
            ['2024-01-02 03:04:05.123456', None, '2024-06-01 23:59:59'], format='ISO8601',
        ).as_unit('us').tz_localize('UTC'),
    })
'''

EXPORT = '''
use mage::mssql::{MsSql, WritePolicy};
use mage::prelude::*;

fn export_data(rows: DataFrame, vars: Vars) -> Result<()> {
    let table: String = vars.get("table")?;
    let written = MsSql::connect()?.write(&rows, &table, WritePolicy::Replace)?;
    println!("wrote {written} rows");
    Ok(())
}
'''

LOAD = '''
use mage::mssql::MsSql;
use mage::prelude::*;

fn load_data(vars: Vars) -> Result<DataFrame> {
    let query: String = vars.get("query")?;
    MsSql::connect()?.query(&query)
}
'''

PASS_ON = '''
@transformer
def keep(rows, *args, **kwargs):
    return rows
'''


@pytest.fixture
def mssql_workspace(mage_project, mssql_schema):
    """The Rust environment with mage::mssql; the mssql profile uses the test's schema."""
    with rust_features.enabled(mage_project, 'mssql') as rust:
        yield rust


def rows(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return [tuple(r) for r in cursor.fetchall()]


@pytest.mark.timeout(1800)
def test_a_frame_round_trips_through_rust_blocks(mage_project, mssql_workspace, mssql_schema):
    schema, connection = mssql_schema
    table = f'from_rust_{uuid.uuid4().hex[:8]}'
    pipeline = build(mage_project, [
        dict(uuid='frame', type='data_loader', code=FRAME),
        dict(uuid='write', type='data_exporter', language='rust', code=EXPORT,
             upstream=['frame'], config=PROFILE),
    ])
    run = execute_pipeline(pipeline, table=table)
    assert run.status.value == 'completed', error_of(run)
    assert rows(connection, f'SELECT id, count, amount, exact, label, at FROM {schema}.{table} '
                            'ORDER BY id') == [
        (1, 10, 0.5, decimal.Decimal('1.25'), 'a', dt.datetime(2024, 1, 2, 3, 4, 5, 123456)),
        (2, None, None, None, None, dt.datetime(2024, 6, 1)),
        (3, 2**62, 2.25, decimal.Decimal('-10000000.01'), 'é', None),
    ]
    # As UTC date-times: servers write datetimeoffset text differently.
    assert rows(connection, f'SELECT CAST(SWITCHOFFSET(at_utc, 0) AS DATETIME2(6)) '
                            f'FROM {schema}.{table} ORDER BY id') == [
        (dt.datetime(2024, 1, 2, 3, 4, 5, 123456),), (None,),
        (dt.datetime(2024, 6, 1, 23, 59, 59),)]
    assert rows(connection, 'SELECT t.name, c.scale FROM sys.columns c JOIN sys.types t '
                            'ON t.user_type_id = c.user_type_id WHERE c.object_id = '
                            f"OBJECT_ID('{schema}.{table}') AND c.name = 'at_utc'") == [
        ('datetimeoffset', 6)]

    reader = build(mage_project, [
        dict(uuid='read', type='data_loader', language='rust', code=LOAD, config=PROFILE),
        dict(uuid='keep', type='transformer', code=PASS_ON, upstream=['read']),
    ])
    run = execute_pipeline(reader, query=f'SELECT * FROM {schema}.{table} ORDER BY id')
    assert run.status.value == 'completed', error_of(run)
    back = output(reader, run, 'keep').to_dicts()
    assert [r['count'] for r in back] == [10, None, 2**62]
    assert [r['label'] for r in back] == ['a', None, 'é']
    assert [r['exact'] for r in back] == [decimal.Decimal('1.25'), None,
                                          decimal.Decimal('-10000000.01')]
    assert back[0]['at'] == dt.datetime(2024, 1, 2, 3, 4, 5, 123456)


def test_exact_decimals_and_a_failure_that_says_why(mage_project, mssql_workspace,
                                                    mssql_schema):
    schema, connection = mssql_schema
    with connection.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.exact (n DECIMAL(30, 10))')
        cursor.execute(f"INSERT INTO {schema}.exact VALUES (12345678901234567890.0123456789)")
    reader = build(mage_project, [
        dict(uuid='read', type='data_loader', language='rust', code=LOAD, config=PROFILE),
        dict(uuid='keep', type='transformer', code=PASS_ON, upstream=['read']),
    ])
    run = execute_pipeline(reader, query=f'SELECT n FROM {schema}.exact')
    assert run.status.value == 'completed', error_of(run)
    value = output(reader, run, 'keep').to_dicts()[0]['n']
    assert value == decimal.Decimal('12345678901234567890.0123456789')

    run = execute_pipeline(reader, query='SELECT * FROM no_such_table')
    assert run.status.value == 'failed'
    assert 'no_such_table' in error_of(run, 'read')


@pytest.mark.timeout(1800)
def test_the_mssql_templates_write_and_read_back_a_table(mage_project, mssql_workspace,
                                                        mssql_schema):
    """The loader and exporter templates of the block menus, against SQL Server."""
    from integration_tests.rust_templates import template

    table = f'from_template_{uuid.uuid4().hex[:8]}'
    writer = build(mage_project, [
        dict(uuid='frame', type='data_loader', code=FRAME),
        dict(uuid='write', type='data_exporter', language='rust',
             code=template('data_exporters/rust/mssql.rs'), upstream=['frame'],
             config=PROFILE),
    ])
    run = execute_pipeline(writer, table=table)
    assert run.status.value == 'completed', error_of(run)
    reader = build(mage_project, [
        dict(uuid='read', type='data_loader', language='rust',
             code=template('data_loaders/rust/mssql.rs'), config=PROFILE),
        dict(uuid='keep', type='transformer', code=PASS_ON, upstream=['read']),
    ])
    run = execute_pipeline(reader, query=f'SELECT * FROM {mssql_schema[0]}.{table}')
    assert run.status.value == 'completed', error_of(run)
    back = sorted(output(reader, run, 'keep').to_dicts(), key=lambda r: r['id'])
    assert [r['id'] for r in back] == [1, 2, 3]
    assert [r['label'] for r in back] == ['a', None, 'é']
