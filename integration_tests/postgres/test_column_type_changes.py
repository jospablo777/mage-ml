"""
A stream whose column changes type after its table was made (I-887). Numbers into a column
the table holds as bigint were rounded without a word (9.5 written as 10); text into it
failed with PostgreSQL's cast error. The destination now refuses both before writing a row,
naming the column, both types and the ALTER TABLE that changes it; a widening it can write
as it is (whole numbers into double precision, anything into text) goes on.
"""
from integration_tests.postgres.test_singer_destination_parity import (
    record,
    schema_line,
    write,
)


def lines(kind, values):
    return [schema_line('items', {'id': {'type': ['integer']}, 'v': {'type': ['null', kind]}},
                        key_properties=['id'])] + [record('items', id=i, v=v)
                                                   for i, v in values]


def test_values_the_table_would_change_are_refused(postgres_settings, pg, schema, tmp_path):
    code, _, output = write('rust', postgres_settings, schema, 'items',
                            lines('integer', [(1, 5)]), tmp_path)
    assert code == 0, output[-3000:]
    for kind, value, problem in (('number', 9.5, 'would be rounded to whole numbers'),
                                 ('string', 'seven', 'does not write text into it')):
        code, _, output = write('rust', postgres_settings, schema, 'items',
                                lines(kind, [(2, value)]), tmp_path)
        assert code != 0
        assert f'Column "v" of "{schema}"."items" is bigint' in output, output[-3000:]
        assert problem in output and 'ALTER TABLE' in output, output[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT id, v FROM {schema}.items ORDER BY id')
        assert cursor.fetchall() == [(1, 5)]


def test_a_column_that_holds_the_values_as_they_are_is_written(
        postgres_settings, pg, schema, tmp_path):
    code, _, output = write('rust', postgres_settings, schema, 'items',
                            lines('number', [(1, 1.5)]), tmp_path)
    assert code == 0, output[-3000:]
    code, _, output = write('rust', postgres_settings, schema, 'items',
                            lines('integer', [(2, 7)]), tmp_path)
    assert code == 0, output[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT id, v FROM {schema}.items ORDER BY id')
        assert cursor.fetchall() == [(1, 1.5), (2, 7.0)]
