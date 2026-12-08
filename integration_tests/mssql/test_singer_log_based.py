"""
LOG_BASED SQL Server streams on the engine (SINGER_GAPS C2; MageML's Python source read
FULL_TABLE and INCREMENTAL only), read from change data capture: the first sync reads the
table and bookmarks where CDC's log ends, the next ones read the capture instance's changes
after it (inserts, updates as the new row, an update of the key as a delete and an insert,
deletes with _mage_deleted_at), each value as a full read gives it. A table without CDC and
a bookmark CDC no longer keeps are refused by name.

SQL Server only (Babelfish has no CDC): CI runs it in the SQL Server step and deselects it
on Babelfish. The capture job needs SQL Server Agent, which the test servers do not run:
the test runs a capture pass itself (sys.sp_cdc_scan).
"""
import json
import time
import uuid

import pytest

from integration_tests.mssql.test_singer import catalog_of, records, run, settings


@pytest.fixture
def cdc_database(mssql_settings):
    """A database with CDC on, dropped after the test; its connection (autocommit)."""
    import pymssql

    admin = pymssql.connect(server=mssql_settings['host'], port=str(mssql_settings['port']),
                            user=mssql_settings['user'], password=mssql_settings['password'],
                            database=mssql_settings['database'], autocommit=True)
    with admin.cursor() as cursor:
        cursor.execute('SELECT @@VERSION')
        if 'babelfish' in str(cursor.fetchone()[0]).lower():
            admin.close()
            pytest.skip('Babelfish has no change data capture (CI runs this on SQL Server)')
    name = f'it_cdc_{uuid.uuid4().hex[:8]}'
    with admin.cursor() as cursor:
        cursor.execute(f'CREATE DATABASE {name}')
    connection = pymssql.connect(server=mssql_settings['host'], port=str(mssql_settings['port']),
                                 user=mssql_settings['user'],
                                 password=mssql_settings['password'], database=name,
                                 autocommit=True)
    with connection.cursor() as cursor:
        execute_retrying_deadlocks(cursor, 'EXEC sys.sp_cdc_enable_db')
    yield name, connection
    # CDC's own work in the database deadlocked the DROP in CI (1205): CDC goes first, and a
    # drop chosen as a deadlock victim is tried again.
    with connection.cursor() as cursor:
        try:
            cursor.execute('EXEC sys.sp_cdc_disable_db')
        except pymssql.Error:
            pass
    connection.close()
    for attempt in range(3):
        try:
            with admin.cursor() as cursor:
                cursor.execute(f'ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE')
                cursor.execute(f'DROP DATABASE {name}')
            break
        except pymssql.OperationalError as error:
            if '1205' not in str(error) or attempt == 2:
                raise
            time.sleep(2)
    admin.close()


def capture(connection, table, at_least):
    """A capture pass, as SQL Server Agent's capture job makes, until the change table has
    `at_least` rows."""
    deadline = time.monotonic() + 60
    while True:
        with connection.cursor() as cursor:
            try:
                cursor.execute('EXEC sys.sp_cdc_scan @maxtrans = 500, @maxscans = 10, '
                               '@continuous = 0')
            except Exception:
                # The capture job is running (a server with Agent): it captures by itself.
                pass
            cursor.execute(f'SELECT COUNT(*) FROM cdc.dbo_{table}_CT')
            if cursor.fetchone()[0] >= at_least:
                return
        assert time.monotonic() < deadline, 'change data capture captured nothing'
        time.sleep(0.5)


def execute(connection, *statements):
    with connection.cursor() as cursor:
        for statement in statements:
            execute_retrying_deadlocks(cursor, statement)


def execute_retrying_deadlocks(cursor, statement, attempts=4):
    """
    Runs a statement, again when SQL Server picked it as a deadlock's victim (1205, also
    inside 22832 from sp_cdc_enable_table). Enabling CDC creates SQL Server's capture and
    cleanup jobs, which deadlocked with another test's in CI (2026-12-08); SQL Server's
    advice for a victim is to run it again.
    """
    import time

    import pymssql

    for attempt in range(attempts):
        try:
            return cursor.execute(statement)
        except pymssql.Error as error:
            text = str(error)
            if attempt + 1 == attempts or ('1205' not in text and 'deadlock' not in text):
                raise
            time.sleep(1 + attempt)


def messages(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line) for line in result.stdout.splitlines()
            if line.startswith('{"type": "') and not line.startswith('{"type": "LOG"')]


def last_state(found):
    return [m['value'] for m in found if m['type'] == 'STATE'][-1]


def sync(config, path, state=None):
    arguments = ['--catalog', path]
    if state is not None:
        arguments += ['--state_json', json.dumps(state)]
    return messages(run('source', config, arguments))


def test_the_table_then_its_changes_from_change_data_capture(mssql_settings, cdc_database,
                                                           tmp_path):
    database, connection = cdc_database
    execute(connection,
            'CREATE TABLE dbo.orders (id INT PRIMARY KEY, note NVARCHAR(40), '
            'amount DECIMAL(10, 2), m MONEY, at DATETIME2(3), flag BIT)',
            "INSERT INTO dbo.orders VALUES (1, N'one', 1.50, 922337203685477.5807, "
            "'2026-01-02 03:04:05.678', 1), (2, N'two', NULL, NULL, NULL, 0), "
            "(3, N'thrée', 3.25, 0, '2026-03-04 00:00:00', NULL)",
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', "
            '@role_name = NULL',
            "INSERT INTO dbo.orders VALUES (0, N'zero', 0, 0, NULL, 0)")
    capture(connection, 'orders', 1)
    config = settings(dict(mssql_settings, database=database), 'dbo')
    _, path = catalog_of(config, ['orders'], tmp_path, replication_method='LOG_BASED')

    first = sync(config, path)
    schema = next(m for m in first if m['type'] == 'SCHEMA')
    assert schema['replication_method'] == 'LOG_BASED'
    assert schema['schema']['properties']['_mage_deleted_at']['format'] == 'date-time'
    assert (schema['unique_constraints'], schema['unique_conflict_method']) == (['id'], 'UPDATE')
    assert sorted(m['record']['id'] for m in first if m['type'] == 'RECORD') == [0, 1, 2, 3]
    bookmark = last_state(first)['bookmarks']['orders']
    assert bookmark['initial_full_table_complete'] is True
    assert bookmark['capture_instance'] == 'dbo_orders'
    assert bookmark['lsn'].startswith('0x') and len(bookmark['lsn']) == 22

    execute(connection,
            "INSERT INTO dbo.orders VALUES (4, N'new', 4.75, 12.3456, '2026-05-06 07:08:09', 1)",
            "UPDATE dbo.orders SET note = N'changed', amount = 9.99 WHERE id = 1",
            'UPDATE dbo.orders SET id = 30 WHERE id = 3',
            'DELETE FROM dbo.orders WHERE id = 2')
    capture(connection, 'orders', 6)
    second = sync(config, path, last_state(first))
    changes = [m['record'] for m in second if m['type'] == 'RECORD']
    assert [(r['id'], r['_mage_deleted_at'] is not None) for r in changes] == [
        (4, False), (1, False), (3, True), (30, False), (2, True)]
    # Each change's values are a full read's of the same row.
    (tmp_path / 'full').mkdir()
    _, full_path = catalog_of(config, ['orders'], tmp_path / 'full',
                              replication_method='FULL_TABLE')
    table = {r['id']: r for r in records(run('source', config, ['--catalog', full_path]))}
    latest = {}
    for record in changes:
        deleted = record.pop('_mage_deleted_at')
        if deleted:
            latest.pop(record['id'], None)
        else:
            latest[record['id']] = record
    assert latest == {key: table[key] for key in (1, 4, 30)}
    assert latest[1]['m'] == table[1]['m'] == 922337203685477.5807
    deleted_two = changes[4]
    assert deleted_two['note'] == 'two'

    third = sync(config, path, last_state(second))
    assert [m for m in third if m['type'] == 'RECORD'] == []
    assert last_state(third)['bookmarks']['orders']['lsn'] == \
        last_state(second)['bookmarks']['orders']['lsn']


def test_a_table_without_change_data_capture_is_refused(mssql_settings, cdc_database, tmp_path):
    database, connection = cdc_database
    execute(connection, 'CREATE TABLE dbo.plain (id INT PRIMARY KEY, v INT)',
            'INSERT INTO dbo.plain VALUES (1, 1)')
    config = settings(dict(mssql_settings, database=database), 'dbo')
    _, path = catalog_of(config, ['plain'], tmp_path, replication_method='LOG_BASED')
    result = run('source', config, ['--catalog', path])
    assert result.returncode != 0
    assert 'change data capture, which is off' in result.stdout + result.stderr
    assert '"type": "RECORD"' not in result.stdout


def test_a_bookmark_older_than_change_data_capture_keeps_is_refused(mssql_settings,
                                                                   cdc_database, tmp_path):
    database, connection = cdc_database
    execute(connection, 'CREATE TABLE dbo.kept (id INT PRIMARY KEY, v INT)',
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'kept', "
            '@role_name = NULL',
            'INSERT INTO dbo.kept VALUES (1, 1)')
    capture(connection, 'kept', 1)
    config = settings(dict(mssql_settings, database=database), 'dbo')
    _, path = catalog_of(config, ['kept'], tmp_path, replication_method='LOG_BASED')
    state = {'bookmarks': {'kept': {'initial_full_table_complete': True,
                                    'lsn': '0x00000000000000000001'}}}
    result = run('source', config, ['--catalog', path, '--state_json', json.dumps(state)])
    assert result.returncode != 0
    assert 'no longer has the changes after the bookmark' in result.stdout + result.stderr


def test_the_tutorial_pipeline_copies_the_table_then_its_changes(
        mage_project, mssql_settings, cdc_database, postgres_settings, schema, pg,
        monkeypatch):
    """docs/guides/sqlserver-log-based.mdx, run by Mage as its scheduler runs it, with a
    capture pass in place of SQL Server Agent's capture job."""
    import textwrap

    from integration_tests.mage_runner import run_integration_pipeline
    from integration_tests.mssql.test_singer import settings as mssql_config
    from integration_tests.postgres.test_integrations import (
        connection_config,
        singer_binary,
    )
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    database, connection = cdc_database
    with connection.cursor() as cursor:
        cursor.execute('CREATE TABLE dbo.orders (id INT PRIMARY KEY, status NVARCHAR(20), '
                       'amount DECIMAL(10, 2))')
        cursor.executemany('INSERT INTO dbo.orders VALUES (%d, %s, %s)',
                           [(i, 'placed', f'{i * 1.25:.2f}') for i in range(1, 101)])
        execute_retrying_deadlocks(cursor, "EXEC sys.sp_cdc_enable_table "
                                   "@source_schema = N'dbo', @source_name = N'orders', "
                                   '@role_name = NULL')
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    source = mssql_config(dict(mssql_settings, database=database), 'dbo')
    found = run('source', source, ['--discover', '--selected_streams_json', '["orders"]'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for stream in catalog['streams']:
        stream['replication_method'] = 'LOG_BASED'
        stream['destination_table'] = 'orders'
        for item in stream['metadata']:
            item['metadata']['selected'] = True
    name = f'log_based_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                               repo_path=mage_project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)

    def block(kind, connector, config):
        created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                               else 'data_exporter', mage_project, language='yaml')
        with open(created.file_path, 'w') as file:
            file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in config.items()), '  ') + '\n')
        return created

    loader = block('source', 'mssql', source)
    exporter = block('destination', 'postgresql',
                     connection_config(postgres_settings, schema, table='orders'))
    pipeline.add_block(loader)
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    def rows():
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT id, status, _mage_deleted_at IS NOT NULL '
                           f'FROM {schema}.orders ORDER BY id')
            found = {row[0]: row[1:] for row in cursor.fetchall()}
        pg.rollback()
        return found

    run_integration_pipeline(pipeline.uuid)
    assert len(rows()) == 100

    execute(connection, "UPDATE dbo.orders SET status = N'shipped' WHERE id = 7",
            'DELETE FROM dbo.orders WHERE id = 8',
            "INSERT INTO dbo.orders VALUES (101, N'placed', 126.25)")
    capture(connection, 'orders', 3)
    second = run_integration_pipeline(pipeline.uuid)
    logs = '\n'.join(str(block_run.logs) for block_run in second.block_runs
                     if '_source' in block_run.block_uuid)
    assert 'Reading the changes of orders from change data capture (dbo_orders)' in logs
    found = rows()
    assert found[7] == ('shipped', False)
    assert found[8] == ('placed', True)
    assert found[101] == ('placed', False)
    assert len(found) == 101


def test_discovery_leaves_out_the_tables_sql_server_makes(mssql_settings, cdc_database):
    """sp_cdc_enable_db makes dbo.systranschemas, a table of SQL Server's own: discovery
    listed it as a stream, and a LOG_BASED sync of every stream failed on it."""
    database, connection = cdc_database
    execute(connection, 'CREATE TABLE dbo.mine (id INT PRIMARY KEY)')
    config = settings(dict(mssql_settings, database=database), 'dbo')
    found = run('source', config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    assert [s['tap_stream_id'] for s in catalog['streams']] == ['mine']


def test_sql_variant_and_money_changes_read_as_the_table_reads_them(
        mssql_settings, cdc_database, tmp_path):
    """A change table's sql_variant and money columns go through the same reads as the
    table's (each value as its base type; money with four decimals)."""
    database, connection = cdc_database
    execute(connection,
            'CREATE TABLE dbo.mixed (id INT PRIMARY KEY, v SQL_VARIANT, m MONEY)',
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'mixed', "
            '@role_name = NULL')
    config = settings(dict(mssql_settings, database=database), 'dbo')
    _, path = catalog_of(config, ['mixed'], tmp_path, replication_method='LOG_BASED')
    first = sync(config, path)
    for number, value in enumerate(['CAST(42 AS INT)', "CAST(N'text' AS NVARCHAR(10))",
                                    'CAST(1.500 AS DECIMAL(10, 3))', 'NULL'], 1):
        execute(connection, f'INSERT INTO dbo.mixed VALUES ({number}, {value}, 12.3456)')
    capture(connection, 'mixed', 4)
    changes = [m for m in sync(config, path, last_state(first)) if m['type'] == 'RECORD']
    assert [(r['record']['v'], r['record']['m']) for r in changes] == [
        (42, 12.3456), ('text', 12.3456), (1.5, 12.3456), (None, 12.3456)]
