"""
A LOG_BASED stream whose table was renamed or dropped (I-884). The source looked the table's
change data capture up by its name, found none and said capture was off ("Turn it on: EXEC
sys.sp_cdc_enable_db ..."), sending the person the wrong way; it now says the table is gone.
Runs on both servers: the check comes before any change data capture.
"""
import json

from integration_tests.mssql.test_singer import catalog_of, execute, run, settings


def test_a_missing_table_is_named_not_taken_for_capture_turned_off(
        mssql_settings, mssql_schema, tmp_path):
    schema, connection = mssql_schema
    execute(connection, f'CREATE TABLE {schema}.orders (id int PRIMARY KEY, v nvarchar(20))',
            f"INSERT INTO {schema}.orders VALUES (1, N'a')")
    config = settings(mssql_settings, schema)
    _, path = catalog_of(config, ['orders'], tmp_path, replication_method='LOG_BASED')
    execute(connection, f"EXEC sp_rename '{schema}.orders', 'orders_renamed', 'OBJECT'")
    state = tmp_path / 'state.json'
    state.write_text(json.dumps({'bookmarks': {'orders': {'lsn': '0x00000001000000010001'}}}))
    result = run('source', config, ['--catalog', path, '--state', state])
    output = result.stdout + result.stderr
    assert result.returncode != 0, output[-3000:]
    assert f'table {schema}.orders is not in the database: it was renamed or dropped' in output, \
        output[-3000:]
    assert 'Turn it on' not in output
