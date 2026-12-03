"""
Discovery on the engine (`mage-service singer source postgresql --discover`) against the
Python source's, on the same tables: the same catalog text for all streams and for some,
the same stream list, and the same connection test outcome.
"""
import json
import subprocess
import sys

from integration_tests.postgres.test_integrations import SOURCE, connection_config
from integration_tests.postgres.test_singer_destination_parity import singer_binary
from integration_tests.postgres.test_singer_source_parity import ODD_TABLE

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


def test_discovery_is_the_same(postgres_settings, pg, schema):
    with pg.cursor() as cursor:
        cursor.execute(ODD_TABLE.replace('{schema}', schema))
        cursor.execute(MORE.replace('{schema}', schema))
    pg.commit()
    config = connection_config(postgres_settings, schema)
    for flags in (['--discover'],
                  ['--discover', '--selected_streams_json', json.dumps(['odd', 'keyed'])],
                  ['--discover', '--discover_streams']):
        python = run('python', config, *flags)
        rust = run('rust', config, *flags)
        assert python[0] == 0, python[2]
        assert rust[0] == 0, rust[2]
        assert rust[1] == python[1], flags
        assert json.loads(rust[1]), flags
    catalog = json.loads(run('rust', config, '--discover')[1])
    assert {s['tap_stream_id'] for s in catalog['streams']} == {
        'odd', 'keyed', 'child', 'a_view', 'a_matview'}


def test_a_connection_test_fails_and_passes_as_in_python(postgres_settings, schema):
    config = connection_config(postgres_settings, schema)
    assert run('rust', config, '--test_connection')[0] == 0
    wrong = dict(config, password='not the password')
    python = run('python', wrong, '--test_connection')
    rust = run('rust', wrong, '--test_connection')
    assert python[0] != 0 and rust[0] != 0
    assert 'password' in rust[2].lower(), rust[2]


def test_streams_that_add_new_fields_sync_the_new_columns(postgres_settings, pg, schema,
                                                         tmp_path):
    from integration_tests.postgres.test_integrations import discover, select
    from integration_tests.postgres.test_singer_source_parity import assert_same, both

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
    python, rust = both(config_path, catalog_path, tmp_path)
    assert_same(python, rust, rows=2)
    schema_line = next(line for line in rust[1] if line.startswith('{"type": "SCHEMA"'))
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
    for catalog_path, state, query in cases:
        flags = ['--catalog', str(catalog_path), '--selected_streams_json', '["src"]',
                 '--count_records']
        if state:
            flags += ['--state_json', json.dumps(state)]
        if query:
            flags += ['--query_json', json.dumps(query)]
        python = run('python', config, *flags)
        rust = run('rust', config, *flags)
        assert python[0] == 0, python[2]
        assert rust[0] == 0, rust[2]
        assert rust[1] == python[1]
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

        python, rust = sample('python'), sample('rust')
        assert rust[0] == 0, rust[2]
        rs_line = json.loads(rust[1][0])
        if stream == 'odd':
            # I-695: Python's sample of bytea and uuid columns failed (to_json read them as
            # bytes). The engine's shows each value as the sync writes it.
            assert python[0] != 0 and 'UnicodeDecodeError' in python[2], python[2]
            values = json.loads(rs_line['sample_data'])
            assert len(values['id']) == 3
            assert values['tstz']['1'] == '2026-01-02T03:04:05.123000+00:00', values['tstz']
            assert values['d']['1'] == '0001-01-01', values['d']
            assert values['n2']['0'] == 1.5, values['n2']
            continue
        assert python[0] == 0, python[2]
        py_line = json.loads(python[1][0])
        assert rs_line == py_line, (stream, rs_line['sample_data'][:3000],
                                    py_line['sample_data'][:3000])
        assert len(json.loads(rs_line['sample_data'])['id']) == 120
