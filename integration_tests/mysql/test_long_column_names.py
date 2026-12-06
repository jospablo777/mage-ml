"""
Names MySQL refuses: more than 64 characters (error 1059, naming only the first one), or two
columns that become one (MySQL compares names without case). The destination names every
such column before any DDL and says what to do.
"""
from integration_tests.mysql.test_singer_destination_parity import (
    record,
    schema_line,
    write,
)

LONG = 'a_very_long_column_name_that_goes_on_and_on_for_more_than_sixty_four_characters'


def test_names_mysql_refuses_are_named_at_once(mysql_settings, my, mysql_database, tmp_path):
    lines = [schema_line('items', {'id': {'type': ['integer']},
                                   f'{LONG}_one': {'type': ['null', 'string']},
                                   f'{LONG}_two': {'type': ['null', 'string']},
                                   'Total': {'type': ['null', 'string']},
                                   'total': {'type': ['null', 'string']}},
                         key_properties=['id']),
             record('items', id=1)]
    code, _, output = write('rust', mysql_settings, mysql_database, 'items', lines, tmp_path)
    assert code != 0
    assert f'"{LONG}_one" (83)' in output and f'"{LONG}_two" (83)' in output, output[-3000:]
    assert '"Total" and "total" both become "total"' in output, output[-3000:]
    assert 'Rename them before the destination' in output
    # Nothing was created.
    with my.cursor() as cursor:
        cursor.execute('SELECT count(*) FROM information_schema.tables '
                       'WHERE table_schema = %s AND table_name = %s', (mysql_database, 'items'))
        assert cursor.fetchone()[0] == 0


def test_unicode_names_within_the_limit_sync(mysql_settings, my, mysql_database, tmp_path):
    name = 'título_más_largo_ñandú_' + 'ñ' * 30
    lines = [schema_line('items', {'id': {'type': ['integer']}, name: {'type': ['null', 'string']}},
                         key_properties=['id'])]
    for run in range(2):
        rows = [record('items', id=run, **{name: 'é'})]
        code, _, output = write('rust', mysql_settings, mysql_database, 'items', lines + rows,
                                tmp_path / str(run))
        assert code == 0, output[-3000:]
    with my.cursor() as cursor:
        cursor.execute(f'SELECT count(*) FROM `{mysql_database}`.items')
        assert cursor.fetchone()[0] == 2
