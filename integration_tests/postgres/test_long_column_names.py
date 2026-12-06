"""
Column names PostgreSQL cuts (it keeps 63 bytes of a name, I-883). A table with a longer
name was written once, then every later sync failed adding the column again ("already
exists"): the names were compared uncut with the table's. Two names that become one column
failed with "specified more than once"; the destination now names them.
"""
from integration_tests.postgres.test_singer_destination_parity import (
    record,
    schema_line,
    write,
)

LONG = 'a_very_long_column_name_that_goes_on_and_on_for_more_than_sixty_three_bytes'


def test_a_long_column_name_syncs_again_and_again(postgres_settings, pg, schema, tmp_path):
    lines = [schema_line('items', {'id': {'type': ['integer']},
                                   f'{LONG}_one': {'type': ['null', 'string']},
                                   'título_más_largo_' * 5: {'type': ['null', 'string']}},
                         key_properties=['id'])]
    for run in range(3):
        rows = [record('items', id=run * 10 + i, **{f'{LONG}_one': f'v{run}{i}',
                                                   'título_más_largo_' * 5: 'é'})
                for i in range(2)]
        code, _, output = write('rust', postgres_settings, schema, 'items', lines + rows,
                                tmp_path)
        assert code == 0, f'run {run}: {output[-3000:]}'
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT "{LONG[:63]}") FROM {schema}.items')
        assert cursor.fetchone() == (6, 6)


def test_names_that_become_one_column_are_named(postgres_settings, pg, schema, tmp_path):
    lines = [schema_line('items', {'id': {'type': ['integer']},
                                   f'{LONG}_one': {'type': ['null', 'string']},
                                   f'{LONG}_two': {'type': ['null', 'string']},
                                   'Name': {'type': ['null', 'string']},
                                   'name': {'type': ['null', 'string']}},
                         key_properties=['id']),
             record('items', id=1)]
    code, _, output = write('rust', postgres_settings, schema, 'items', lines, tmp_path)
    assert code != 0
    assert f'"{LONG}_one" and "{LONG}_two" both become' in output, output[-3000:]
    assert '"Name" and "name" both become "name"' in output, output[-3000:]
