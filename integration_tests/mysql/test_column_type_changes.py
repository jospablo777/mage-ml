"""
A stream column whose type changed after its MySQL table was made (I-887): numbers into a
whole-number column were rounded without a word (9.5 written as 10), through LOAD DATA and
INSERT alike. The destination now refuses before writing a row and names the ALTER TABLE.
"""
from integration_tests.mysql.test_singer_destination_parity import (  # noqa: F401
    record,
    schema_line,
    write,
    write_path,
)


def lines(kind, values):
    return [schema_line('items', {'id': {'type': ['integer']}, 'v': {'type': ['null', kind]}},
                        key_properties=['id'])] + [record('items', id=i, v=v)
                                                   for i, v in values]


def test_numbers_into_a_whole_number_column_are_refused(
        mysql_settings, my, mysql_database, tmp_path):
    code, _, output = write('rust', mysql_settings, mysql_database, 'items',
                            lines('integer', [(1, 5)]), tmp_path / 'first')
    assert code == 0, output[-3000:]
    code, _, output = write('rust', mysql_settings, mysql_database, 'items',
                            lines('number', [(2, 9.5)]), tmp_path / 'second')
    assert code != 0
    assert 'is bigint, and the stream now sends it as DOUBLE' in output, output[-3000:]
    assert 'would be rounded to whole numbers' in output and 'MODIFY' in output
    with my.cursor() as cursor:
        cursor.execute(f'SELECT id, v FROM {mysql_database}.items ORDER BY id')
        assert [tuple(r) for r in cursor.fetchall()] == [(1, 5)]


def test_whole_numbers_into_a_double_column_are_written(
        mysql_settings, my, mysql_database, tmp_path):
    for kind, values in (('number', [(1, 1.5)]), ('integer', [(2, 7)])):
        code, _, output = write('rust', mysql_settings, mysql_database, 'items',
                                lines(kind, values), tmp_path / kind)
        assert code == 0, output[-3000:]
    with my.cursor() as cursor:
        cursor.execute(f'SELECT id, v FROM {mysql_database}.items ORDER BY id')
        assert [tuple(r) for r in cursor.fetchall()] == [(1, 1.5), (2, 7.0)]
