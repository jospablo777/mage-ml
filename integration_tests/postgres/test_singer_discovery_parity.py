"""
Discovery on the engine (`mage-service singer source postgresql --discover`) against what
the Python source wrote on the same tables (recorded in singer_expected/
postgresql_discovery.json while it existed): the same catalog for all streams and for some
(in any order: the Python query had none), the same stream list, the same counts and
samples, and a connection test.
"""
import json
import subprocess
import sys

from integration_tests.postgres.test_integrations import (
    SOURCE,
    connection_config,
    singer_binary,
)
from integration_tests.postgres.test_singer_source_parity import ODD_TABLE
from integration_tests.singer_expected import expected, without_intended_differences

MORE = """
CREATE TABLE {schema}.keyed (
    a integer, b text, c text UNIQUE, d bigint DEFAULT 7, "Mixed Case" text, año text,
    PRIMARY KEY (a, b)
);
CREATE TABLE {schema}.child (
    id serial PRIMARY KEY, keyed_c text REFERENCES {schema}.keyed (c), v varchar(3) NOT NULL
);
CREATE VIEW {schema}.a_view AS SELECT id, v FROM {schema}.child;
CREATE MATERIALIZED VIEW {schema}.a_matview AS SELECT a, b FROM {schema}.keyed;
ALTER TABLE {schema}.keyed DROP COLUMN d;
"""


def run(program, config, *flags):
    arguments = ['--config_json', json.dumps(config), *flags]
    if program == 'python':
        command = [sys.executable, str(SOURCE), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'source', 'postgresql', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=300)
    # The output after the log lines.
    lines = result.stdout.splitlines()
    start = next((i for i, line in enumerate(lines)
                  if line.startswith(('{', '[')) and not line.startswith('{"caller"')), None)
    output = '\n'.join(lines[start:]) if start is not None else ''
    return result.returncode, output, result.stderr[-2000:]


def unordered(text):
    """A catalog or stream list whatever order the server gave its streams and columns in:
    the Python source's query had no order, so its text depended on the server."""
    value = json.loads(text)
    if isinstance(value, dict) and 'streams' in value:
        for stream in value['streams']:
            stream['metadata'] = sorted(stream.get('metadata', []),
                                        key=lambda m: json.dumps(m['breadcrumb']))
        value['streams'] = sorted(value['streams'], key=lambda s: s['tap_stream_id'])
    elif isinstance(value, list):
        value = sorted(value, key=lambda s: json.dumps(s, sort_keys=True))
    return value


def test_discovery_is_the_same(postgres_settings, pg, schema):
    with pg.cursor() as cursor:
        cursor.execute(ODD_TABLE.replace('{schema}', schema))
        cursor.execute(MORE.replace('{schema}', schema))
    pg.commit()
    config = connection_config(postgres_settings, schema)
    for key, flags in (
            ('discover', ['--discover']),
            ('discover_some', ['--discover', '--selected_streams_json',
                               json.dumps(['odd', 'keyed'])]),
            ('discover_streams', ['--discover', '--discover_streams'])):
        def python(flags=flags):
            code, output, error = run('python', config, *flags)
            assert code == 0, error
            return output.replace(schema, '{schema}')

        want = expected('postgresql_discovery', key, python,
                        same=lambda a, b: unordered(a) == unordered(b))
        rust = run('rust', config, *flags)
        assert rust[0] == 0, rust[2]
        # The format of exact columns is the one difference on purpose (L-206).
        assert without_intended_differences(unordered(rust[1].replace(schema, '{schema}'))) == \
            unordered(want), flags
        assert json.loads(rust[1]), flags
    catalog = json.loads(run('rust', config, '--discover')[1])
    assert {s['tap_stream_id'] for s in catalog['streams']} == {
        'odd', 'keyed', 'child', 'a_view', 'a_matview'}


def test_a_connection_test_fails_and_passes_as_in_python(postgres_settings, schema):
    config = connection_config(postgres_settings, schema)
    assert run('rust', config, '--test_connection')[0] == 0
    # A wrong password failed the Python source too.
    wrong = dict(config, password='not the password')
    rust = run('rust', wrong, '--test_connection')
    assert rust[0] != 0
    assert 'password' in rust[2].lower(), rust[2]


def test_streams_that_add_new_fields_sync_the_new_columns(postgres_settings, pg, schema,
                                                         tmp_path):
    from integration_tests.postgres.test_integrations import discover, select
    from integration_tests.postgres.test_singer_source_parity import check
    from integration_tests.postgres.test_singer_source_parity import run as sync

    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.src (id integer PRIMARY KEY, a text)')
        cursor.execute(f"INSERT INTO {schema}.src VALUES (1, 'x')")
    pg.commit()
    config_path, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='src')
    saved = json.loads(catalog_path.read_text())
    for stream in saved['streams']:
        stream['auto_add_new_fields'] = True
    catalog_path.write_text(json.dumps(saved))
    # Columns added after the catalog was saved.
    with pg.cursor() as cursor:
        cursor.execute(f'ALTER TABLE {schema}.src ADD COLUMN b integer, ADD COLUMN c jsonb')
        cursor.execute(f"""INSERT INTO {schema}.src VALUES (2, 'y', 7, '{{"k": 1}}')""")
    pg.commit()
    check('auto_add_new_fields', config_path, catalog_path, tmp_path, rows=2)
    _, lines, _ = sync('rust', config_path, catalog_path, tmp_path)
    schema_line = next(line for line in lines if line.startswith('{"type": "SCHEMA"'))
    assert '"b"' in schema_line and '"c"' in schema_line, schema_line


def test_counts_are_the_same(postgres_settings, pg, schema, tmp_path):
    from integration_tests.postgres.test_integrations import discover, select

    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.src (id integer PRIMARY KEY, kind text, '
                       'updated_at timestamptz)')
        cursor.execute(f"INSERT INTO {schema}.src SELECT n, CASE WHEN n % 3 = 0 THEN 'a' "
                       "ELSE 'b' END, timestamptz '2026-01-01' + n * interval '1 hour' "
                       'FROM generate_series(1, 500) n')
    pg.commit()
    config_path, catalog = discover(postgres_settings, schema, tmp_path)
    config = json.loads(config_path.read_text())
    cases = [
        (select(json.loads(json.dumps(catalog)), tmp_path), None, None),
        (select(json.loads(json.dumps(catalog)), tmp_path, replication_method='INCREMENTAL',
                bookmark_properties=['updated_at']),
         dict(bookmarks=dict(src=dict(updated_at='2026-01-10T00:00:00+00:00'))),
         dict(kind='a')),
    ]
    for index, (catalog_path, state, query) in enumerate(cases):
        flags = ['--catalog', str(catalog_path), '--selected_streams_json', '["src"]',
                 '--count_records']
        if state:
            flags += ['--state_json', json.dumps(state)]
        if query:
            flags += ['--query_json', json.dumps(query)]
        def python(flags=flags):
            code, output, error = run('python', config, *flags)
            assert code == 0, error
            return output

        want = expected('postgresql_discovery', f'counts_{index}', python)
        rust = run('rust', config, *flags)
        assert rust[0] == 0, rust[2]
        assert rust[1] == want
        assert json.loads(rust[1])[0]['count'] > 0


def test_sample_data_is_the_same(postgres_settings, pg, schema, tmp_path):
    from integration_tests.postgres.test_integrations import discover, select

    with pg.cursor() as cursor:
        cursor.execute(ODD_TABLE.replace('{schema}', schema))
        # The kinds whose sample text both programs agree on.
        cursor.execute(f'CREATE TABLE {schema}.src (id integer PRIMARY KEY, v text, '
                       'r double precision, b boolean, j jsonb, arr integer[])')
        cursor.execute(f"INSERT INTO {schema}.src SELECT n, 'v/' || n, n / 7.0, n % 2 = 0, "
                       "jsonb_build_object('n', n, 'r', n / 3.0), ARRAY[n, NULL] "
                       'FROM generate_series(1, 300) n')
        cursor.execute(f"UPDATE {schema}.src SET v = NULL, r = NULL, j = NULL WHERE id % 5 = 0")
    pg.commit()
    config_path, catalog = discover(postgres_settings, schema, tmp_path)
    config = dict(json.loads(config_path.read_text()), batch_fetch_limit=120)
    for stream in ('odd', 'src'):
        catalog_path = select(json.loads(json.dumps(catalog)), tmp_path, stream=stream)
        flags = ['--catalog', str(catalog_path), '--selected_streams_json', json.dumps([stream]),
                 '--load_sample_data']

        def sample(program, flags=flags):
            command = ([sys.executable, str(SOURCE)] if program == 'python' else
                       [str(singer_binary()), 'singer', 'source', 'postgresql'])
            result = subprocess.run([*command, '--config_json', json.dumps(config), *flags],
                                    capture_output=True, text=True, timeout=300)
            lines = [line for line in result.stdout.splitlines() if '"SAMPLE_DATA"' in line]
            return result.returncode, lines, result.stderr[-2000:]

        rust = sample('rust')
        assert rust[0] == 0, rust[2]
        rs_line = json.loads(rust[1][0])
        if stream == 'odd':
            # I-695: Python's sample of bytea and uuid columns failed (to_json read them as
            # bytes). The engine's shows each value as the sync writes it.
            values = json.loads(rs_line['sample_data'])
            assert len(values['id']) == 3
            assert values['tstz']['1'] == '2026-01-02T03:04:05.123000+00:00', values['tstz']
            assert values['d']['1'] == '0001-01-01', values['d']
            assert values['n2']['0'] == 1.5, values['n2']
            continue
        def python(sample=sample):
            code, lines, error = sample('python')
            assert code == 0, error
            return json.loads(lines[0])

        py_line = expected('postgresql_discovery', 'sample_src', python)
        # The frame's values, whatever order discovery gave the columns.
        assert {**rs_line, 'sample_data': json.loads(rs_line['sample_data'])} == {
            **py_line, 'sample_data': json.loads(py_line['sample_data'])}, (
            stream, rs_line['sample_data'][:3000], py_line['sample_data'][:3000])
        assert len(json.loads(rs_line['sample_data'])['id']) == 120


def test_a_tap_postgres_config_is_read(postgres_settings, pg, schema):
    """singer-io tap-postgres's settings (SINGER_GAPS E2): `dbname`, `user`, the schema in
    `filter_schemas` and its own read tuning, which is not needed."""
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE "{schema}".tapped (id int PRIMARY KEY)')
    pg.commit()
    config = dict(host=postgres_settings['host'], port=int(postgres_settings['port']),
                  dbname=postgres_settings['dbname'], user=postgres_settings['user'],
                  password=postgres_settings['password'], filter_schemas=schema,
                  itersize=20000, default_replication_method='FULL_TABLE')
    code, output, error = run('rust', config, '--discover')
    assert code == 0, error
    assert 'tapped' in [s['stream'] for s in json.loads(output)['streams']]
    code, _, error = run('rust', dict(config, filter_schemas=f'{schema},other'), '--discover')
    assert code != 0 and 'filter_schemas names 2 schemas' in error
