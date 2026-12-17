"""
Numeric values from a PostgreSQL source keep every digit into a numeric column. The source
writes them as they are (12345678901234567890.1234567890); the destination read each through
a 64-bit float, so 1234567890123456.78 was written as 1234567890123456.80, and
9999999999999999.99 became 1e16 and failed a numeric(18, 2) column with an overflow.
"""
import json

import pytest

from integration_tests.postgres.test_integrations import (
    connection_config,
    destination,
    discover,
    run,
    select,
    source,
)


def sync_lines(postgres_settings, schema, tmp_path):
    """The source's lines as it writes them, into the destination: no reader in between."""
    config, catalog = discover(postgres_settings, schema, tmp_path)
    output = run([*source(), '--config', config, '--catalog', select(catalog, tmp_path)])
    lines = [line for line in output.splitlines() if line.startswith('{"type": "')]
    (tmp_path / 'input.jsonl').write_text('\n'.join(lines) + '\n')
    run([*destination(), '--config_json',
         json.dumps(connection_config(postgres_settings, schema, table='dst')),
         '--input_file_path', tmp_path / 'input.jsonl', '--state', tmp_path / 'state.json'])


@pytest.mark.parametrize('key', ['PRIMARY KEY', ''], ids=['upserted', 'inserted'])
def test_numeric_values_keep_every_digit_into_numeric_columns(
    postgres_settings, pg, schema, tmp_path, key,
):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.src (id int {key}, amount numeric(18, 2), '
                       'big numeric(38, 10), free numeric, d double precision)')
        cursor.execute(f"""INSERT INTO {schema}.src VALUES
            (1, 1234567890123456.78, 12345678901234567890.1234567890, 0.1, 0.1),
            (2, 9999999999999999.99, 1.0000000001, 1234567890.12345678901234567890,
             1.7976931348623157e308),
            (3, -0.07, -0.0000000001, 0.000000000000000000000000000001, -2.5)""")
        cursor.execute(f'CREATE TABLE {schema}.dst (id bigint {key}, amount numeric(18, 2), '
                       'big numeric(38, 10), free numeric, d double precision)')
    pg.commit()

    sync_lines(postgres_settings, schema, tmp_path)

    with pg.cursor() as cursor:
        cursor.execute(f'SELECT s.id FROM {schema}.src s JOIN {schema}.dst d USING (id) '
                       'WHERE s.amount = d.amount AND s.big = d.big AND s.free = d.free '
                       'AND s.d = d.d')
        same = sorted(row[0] for row in cursor.fetchall())
        cursor.execute(f'SELECT id, amount::text, big::text, free::text, d FROM {schema}.dst '
                       'ORDER BY id')
        rows = cursor.fetchall()
    pg.rollback()
    assert same == [1, 2, 3], rows


def test_a_table_made_from_numeric_columns_keeps_every_digit(
    postgres_settings, pg, schema, tmp_path,
):
    """The destination made numbers double precision columns, so a new table rounded a
    source's numeric values to 15 to 17 digits; discovery now says a column is exact."""
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.src (id int PRIMARY KEY, amount numeric(18, 2), '
                       'big numeric(38, 10), d double precision)')
        cursor.execute(f"""INSERT INTO {schema}.src VALUES
            (1, 1234567890123456.78, 12345678901234567890.1234567890, 0.1),
            (2, 9999999999999999.99, -0.0000000001, 1.7976931348623157e308)""")
    pg.commit()

    sync_lines(postgres_settings, schema, tmp_path)

    with pg.cursor() as cursor:
        cursor.execute("SELECT column_name, data_type FROM information_schema.columns "
                       f"WHERE table_schema = '{schema}' AND table_name = 'dst' "
                       "AND column_name IN ('amount', 'big', 'd') ORDER BY 1")
        types = cursor.fetchall()
        cursor.execute(f'SELECT s.id FROM {schema}.src s JOIN {schema}.dst d USING (id) '
                       'WHERE s.amount = d.amount AND s.big = d.big AND s.d = d.d')
        same = sorted(row[0] for row in cursor.fetchall())
    pg.rollback()
    assert types == [('amount', 'numeric'), ('big', 'numeric'), ('d', 'double precision')]
    assert same == [1, 2]
