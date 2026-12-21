"""
The SQL Server source's Python program (the opt-in fallback, mage-ml[singer-python]) and the
engine on a table of every SQL Server type with edge values: the same catalog and the same
records, but for the differences the engine makes on purpose (values.rs): bytes as `\\x` hex
always (Python wrote raw characters for bytes that decode as UTF-8), `bit` typed boolean and
`money` number (Python typed both string and sent booleans and numbers).

Babelfish rounds TIME(7) '23:59:59.9999999' to 24:00:00, which Python's time cannot hold
(the engine writes 24:00:00, I-802): the table's latest time has six digits.

The Python program needs an ODBC driver, which MageML never installs: FreeTDS's (CI installs
it) or Microsoft's. The test runs where the machine has one and skips elsewhere. Babelfish
refuses FreeTDS's sign-in, so on Babelfish it needs Microsoft's driver; CI runs it on SQL
Server only.
"""
import decimal
import json
import subprocess
import sys
from pathlib import Path

import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import (
    EXACT_NUMBER_FORMAT,
    without_intended_differences,
)

PROGRAM = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
           / 'sources' / 'mssql' / '__init__.py')

TABLE = '''CREATE TABLE {schema}.types_all (
 id INT PRIMARY KEY, b BIGINT, i INT, s SMALLINT, t TINYINT, bt BIT,
 d DECIMAL(38,10), n NUMERIC(5,2), m MONEY, sm SMALLMONEY, f FLOAT, r REAL,
 dt DATE, tm TIME(7), tm3 TIME(3), dtm DATETIME, dt2 DATETIME2(7), sdt SMALLDATETIME,
 dto DATETIMEOFFSET(7), dto0 DATETIMEOFFSET(0), ch CHAR(10), vc VARCHAR(MAX), nch NCHAR(5),
 nvc NVARCHAR(MAX), bin BINARY(4), vb VARBINARY(MAX), g UNIQUEIDENTIFIER, x XML)'''

ROWS = '''INSERT INTO {schema}.types_all VALUES
 (1, 9223372036854775807, -2147483648, 32767, 255, 1,
  1234567890123456789012345678.1234567891, 999.99, 922337203685477.5807, -214748.3648,
  1.7976931348623157E308, 3.4E38, '0001-01-01', '23:59:59.999999', '12:00:00.123',
  '1753-01-01 00:00:00.003', '9999-12-31 23:59:59.9999999', '2079-06-06 23:59:00',
  '2024-01-02 03:04:05.1234567 -05:30', '2024-01-02 03:04:05 +14:00', 'abc',
  'linea' + CHAR(10) + 'nueva', N'日本', N'emoji 😀 tab' + NCHAR(9), 0x01020304, 0x00FF,
  'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', '<a b="1">x</a>'),
 (2, -9223372036854775808, 0, -32768, 0, 0, -0.0000000001, -999.99,
  -922337203685477.5808, 214748.3647, -2.2250738585072014E-308, -1.18E-38, '9999-12-31',
  '00:00:00', '00:00:00', '9999-12-31 23:59:59.997', '0001-01-01', '1900-01-01',
  '0001-01-01 14:00:00 +00:00', '9999-12-31 09:59:59 -14:00', '', '', N'', N'', 0x00000000,
  0x, '00000000-0000-0000-0000-000000000000', '<r/>'),
 (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)'''


def odbc_driver():
    try:
        import pyodbc
    except ImportError:
        return None
    return next((d for d in pyodbc.drivers() if 'SQL Server' in d or d == 'FreeTDS'), None)


def run(program, config, *arguments):
    head = ([sys.executable, '-W', 'ignore', str(PROGRAM)] if program == 'python'
            else [str(singer_binary()), 'singer', 'source', 'mssql'])
    result = subprocess.run([*head, '--config_json', json.dumps(config), *map(str, arguments)],
                            capture_output=True, text=True, timeout=300,
                            cwd=PROGRAM.parents[3])
    assert result.returncode == 0, (program, result.stderr[-3000:])
    return result.stdout


def records(stdout):
    """RECORD lines' records, numbers as Decimals (their digits, not floats)."""
    return [json.loads(line, parse_float=decimal.Decimal)['record']
            for line in stdout.splitlines()
            if line.startswith('{') and '"RECORD"' in line]


def as_python_wrote(record):
    """The engine's record with Python's forms of the values the engine writes otherwise."""
    out = dict(record)
    for column in ('bin', 'vb'):
        value = out[column]
        if isinstance(value, str) and value.startswith('\\x'):
            raw = bytes.fromhex(value[2:])
            try:
                out[column] = raw.decode('utf-8')
            except UnicodeDecodeError:
                pass
    return out


def test_the_python_fallback_reads_what_the_engine_reads(mssql_settings, mssql_schema,
                                                          tmp_path):
    driver = odbc_driver()
    if not driver:
        pytest.skip('No SQL Server ODBC driver is installed here')
    schema, connection = mssql_schema
    with connection.cursor() as cursor:
        cursor.execute('SELECT @@VERSION')
        babelfish = 'babelfish' in str(cursor.fetchone()[0]).lower()
    if babelfish and driver == 'FreeTDS':
        pytest.skip("Babelfish refuses FreeTDS's sign-in; Microsoft's ODBC driver is needed")
    with connection.cursor() as cursor:
        cursor.execute(TABLE.format(schema=schema))
        cursor.execute(ROWS.format(schema=schema))
    config = dict(host=mssql_settings['host'], port=str(mssql_settings['port']),
                  database=mssql_settings['database'], username=mssql_settings['user'],
                  password=mssql_settings['password'], schema=schema, driver=driver)

    def catalog(program):
        out = run(program, config, '--discover', '--selected_streams_json', '["types_all"]')
        return json.loads(out[out.index('{'):out.rindex('}') + 1])

    python_catalog, engine_catalog = catalog('python'), catalog('rust')
    python_schema = python_catalog['streams'][0]['schema']['properties']
    engine_schema = engine_catalog['streams'][0]['schema']['properties']
    # Exact columns carry the exact-number format (L-206) and their scale as multipleOf
    # (L-230) on the engine, on purpose: d is DECIMAL(38,10), n NUMERIC(5,2).
    assert engine_schema['d'] == {
        'format': EXACT_NUMBER_FORMAT, 'multipleOf': 1e-10, 'type': ['null', 'number']}
    assert engine_schema['n'] == {
        'format': EXACT_NUMBER_FORMAT, 'multipleOf': 0.01, 'type': ['null', 'number']}
    engine_schema = without_intended_differences(engine_schema)
    differing = {k for k in python_schema if python_schema[k] != engine_schema.get(k)}
    assert differing == {'bt', 'm', 'sm'}
    assert engine_schema['bt'] == {'type': ['null', 'boolean']}
    assert engine_schema['m'] == engine_schema['sm'] == {'type': ['null', 'number']}

    for stream in python_catalog['streams']:
        stream['replication_method'] = 'FULL_TABLE'
        for item in stream['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(python_catalog))
    python = records(run('python', config, '--catalog', path))
    engine = records(run('rust', config, '--catalog', path))
    assert len(python) == len(engine) == 3
    assert [as_python_wrote(r) for r in engine] == python
    # Exact digits on both sides: money past 2**53, a 38-digit decimal.
    assert engine[0]['m'] == decimal.Decimal('922337203685477.5807')
    assert engine[0]['d'] == decimal.Decimal('1234567890123456789012345678.1234567891')
    assert engine[0]['dtm'] == '1753-01-01T00:00:00.003000'
    assert engine[0]['bin'] == '\\x01020304' and engine[1]['vb'] == '\\x'
