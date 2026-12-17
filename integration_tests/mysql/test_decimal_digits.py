"""
Numbers keep every digit into a DECIMAL column of a table that exists. The destination read
each number through a 64-bit float, so 1234567890123456.78 was written as
1234567890123456.80 and 9999999999999999.99 as 10000000000000000.00.
"""
import json

import pytest

from integration_tests.mysql.test_integrations import (
    connection_config,
    destination,
    run,
)

LINES = [
    '{"type": "SCHEMA", "stream": "dst", "schema": {"properties": {'
    '"id": {"type": ["integer"]}, "amount": {"type": ["null", "number"]}, '
    '"big": {"type": ["null", "number"]}, "d": {"type": ["null", "number"]}}}, '
    '"key_properties": ["id"]{unique}}',
    '{"type": "RECORD", "stream": "dst", "record": {"id": 1, "amount": 1234567890123456.78, '
    '"big": 12345678901234567890.1234567890, "d": 0.1}}',
    '{"type": "RECORD", "stream": "dst", "record": {"id": 2, "amount": 9999999999999999.99, '
    '"big": -0.0000000001, "d": 1.7976931348623157e308}}',
    '{"type": "RECORD", "stream": "dst", "record": {"id": 3, "amount": -0.07, '
    '"big": 1.0000000001, "d": -2.5}}',
]


@pytest.mark.parametrize('key', ['PRIMARY KEY', ''], ids=['upserted', 'inserted'])
def test_numbers_keep_every_digit_into_decimal_columns(
    mysql_settings, my, mysql_database, tmp_path, key,
):
    with my.cursor() as cursor:
        cursor.execute(f'CREATE TABLE dst (id BIGINT {key}, amount DECIMAL(18, 2), '
                       'big DECIMAL(38, 10), d DOUBLE)')
    unique = ', "unique_constraints": ["id"], "unique_conflict_method": "UPDATE"' if key else ''
    lines = [LINES[0].replace('{unique}', unique), *LINES[1:]]
    (tmp_path / 'input.jsonl').write_text('\n'.join(lines) + '\n')

    run([*destination(), '--config_json',
         json.dumps(connection_config(mysql_settings, mysql_database, table='dst')),
         '--input_file_path', tmp_path / 'input.jsonl', '--state', tmp_path / 'state.json'])

    with my.cursor() as cursor:
        cursor.execute('SELECT id, CAST(amount AS CHAR), CAST(big AS CHAR), d FROM dst '
                       'ORDER BY id')
        rows = cursor.fetchall()
    assert rows == [
        (1, '1234567890123456.78', '12345678901234567890.1234567890', 0.1),
        (2, '9999999999999999.99', '-0.0000000001', 1.7976931348623157e308),
        (3, '-0.07', '1.0000000001', -2.5),
    ]
