"""
Discovery on the engine (`mage-service singer source mysql --discover`) against the Python
source's, on the same tables: the same catalog text for all streams and for some, the same
stream list, and the same connection test outcome.
"""
import json
import subprocess
import sys

from integration_tests.mysql.test_integrations import SOURCE, connection_config
from integration_tests.mysql.test_singer_source_parity import ODD_TABLE, singer_binary
from integration_tests.postgres.test_singer_discovery_parity import unordered
from integration_tests.singer_expected import expected, without_intended_differences

MORE = [
    """CREATE TABLE keyed (
        a int, b varchar(10), c varchar(10) UNIQUE, d bigint unsigned DEFAULT 7,
        `Mixed Case` text, año text, e enum('x','y') NOT NULL, flag tinyint(1),
        PRIMARY KEY (a, b))""",
    """CREATE TABLE child (
        id int AUTO_INCREMENT PRIMARY KEY, keyed_c varchar(10),
        v varchar(3) NOT NULL, FOREIGN KEY (keyed_c) REFERENCES keyed (c))""",
    'CREATE VIEW a_view AS SELECT id, v FROM child',
]


def run(program, config, *flags):
    arguments = ['--config_json', json.dumps(config), *flags]
    if program == 'python':
        command = [sys.executable, str(SOURCE), *arguments]
    else:
        command = [str(singer_binary()), 'singer', 'source', 'mysql', *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=300)
    lines = result.stdout.splitlines()
    start = next((i for i, line in enumerate(lines)
                  if line.startswith(('{', '[')) and not line.startswith('{"caller"')), None)
    output = '\n'.join(lines[start:]) if start is not None else ''
    return result.returncode, output, result.stderr[-2000:]


def test_discovery_is_the_same(mysql_settings, my, mysql_database):
    with my.cursor() as cursor:
        cursor.execute(ODD_TABLE)
        for statement in MORE:
            cursor.execute(statement)
    config = connection_config(mysql_settings, mysql_database)
    for key, flags in (
            ('discover', ['--discover']),
            ('discover_some', ['--discover', '--selected_streams_json',
                               json.dumps(['odd', 'keyed'])]),
            ('discover_streams', ['--discover', '--discover_streams'])):
        def python(flags=flags):
            code, output, error = run('python', config, *flags)
            assert code == 0, error
            return output.replace(mysql_database, '{database}')

        want = expected('mysql_discovery', key, python,
                        same=lambda a, b: unordered(a) == unordered(b))
        rust = run('rust', config, *flags)
        assert rust[0] == 0, rust[2]
        # The Python source's query had no order: its text depended on the server (I-741).
        # The format of exact columns (L-206) and a bigint unsigned's maximum (L-296) are the
        # differences on purpose.
        found = unordered(rust[1].replace(mysql_database, '{database}'))
        assert without_intended_differences(found) == unordered(want), flags
        assert json.loads(rust[1]), flags


def test_a_connection_test_fails_and_passes_as_in_python(mysql_settings, mysql_database):
    config = connection_config(mysql_settings, mysql_database)
    assert run('rust', config, '--test_connection')[0] == 0
    # A wrong password failed the Python source too.
    wrong = dict(config, password='not the password')
    rust = run('rust', wrong, '--test_connection')
    assert rust[0] != 0
    assert 'denied' in rust[2].lower(), rust[2]


def test_counts_are_the_same(mysql_settings, my, mysql_database, tmp_path):
    from integration_tests.mysql.test_integrations import discover, select

    with my.cursor() as cursor:
        cursor.execute(
            'CREATE TABLE src (id int PRIMARY KEY, kind varchar(3), updated_at datetime)')
        cursor.execute(
            "INSERT INTO src WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n "
            "WHERE i < 500) SELECT i, IF(i % 3 = 0, 'a', 'b'), "
            "TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i HOUR FROM n")
    my.commit()
    config_path, catalog = discover(mysql_settings, mysql_database, tmp_path)
    config = json.loads(config_path.read_text())
    cases = [
        (select(json.loads(json.dumps(catalog)), tmp_path, stream='src'), None, None),
        (select(json.loads(json.dumps(catalog)), tmp_path, stream='src',
                replication_method='INCREMENTAL', bookmark_properties=['updated_at']),
         dict(bookmarks=dict(src=dict(updated_at='2026-01-10T00:00:00'))), dict(kind='a')),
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

        want = expected('mysql_discovery', f'counts_{index}', python)
        rust = run('rust', config, *flags)
        assert rust[0] == 0, rust[2]
        assert rust[1] == want
        assert json.loads(rust[1])[0]['count'] > 0


def test_sample_data_is_the_same(mysql_settings, my, mysql_database, tmp_path):
    from integration_tests.mysql.test_integrations import discover, select

    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE src (id int PRIMARY KEY, v varchar(20), r double, '
                       'flag tinyint(1), j json, big bigint unsigned)')
        cursor.execute(
            "INSERT INTO src WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n "
            "WHERE i < 300) SELECT i, IF(i % 5 = 0, NULL, CONCAT('v/', i)), "
            "IF(i % 5 = 0, NULL, i / 7), i % 2, JSON_OBJECT('n', i, 'r', i / 3), "
            "18446744073709551615 - i FROM n")
    my.commit()
    config_path, catalog = discover(mysql_settings, mysql_database, tmp_path)
    config = dict(json.loads(config_path.read_text()), batch_fetch_limit=120)
    catalog_path = select(json.loads(json.dumps(catalog)), tmp_path, stream='src')
    flags = ['--catalog', str(catalog_path), '--selected_streams_json', '["src"]',
             '--load_sample_data']

    def sample(program):
        command = ([sys.executable, str(SOURCE)] if program == 'python' else
                   [str(singer_binary()), 'singer', 'source', 'mysql'])
        result = subprocess.run([*command, '--config_json', json.dumps(config), *flags],
                                capture_output=True, text=True, timeout=300)
        lines = [line for line in result.stdout.splitlines() if '"SAMPLE_DATA"' in line]
        return result.returncode, lines, result.stderr[-2000:]

    def python():
        code, lines, error = sample('python')
        assert code == 0, error
        return json.loads(lines[0])

    py_line = expected('mysql_discovery', 'sample_src', python)
    rust = sample('rust')
    assert rust[0] == 0, rust[2]
    rs_line = json.loads(rust[1][0])
    rs_data, py_data = json.loads(rs_line['sample_data']), json.loads(py_line['sample_data'])
    # The engine shows each value as the sync writes it: a JSON column's objects, where
    # Python's sample showed their text (I-695).
    assert py_data.pop('j')['0'] == '{"n": 1, "r": 0.333333333}'
    assert rs_data.pop('j')['0'] == {'n': 1, 'r': 0.333333333}
    assert rs_data == py_data
    assert len(json.loads(rs_line['sample_data'])['id']) == 120


def test_a_tap_mysql_config_is_read(mysql_settings, my, mysql_database):
    """singer-io tap-mysql's settings (SINGER_GAPS E1): `user`, the database in `filter_dbs`,
    `ssl` off, and `session_sqls` run after connecting (a failing one fails the run)."""
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE tapped (id int PRIMARY KEY)')
    config = dict(host=mysql_settings['host'], port=int(mysql_settings['port']),
                  user=mysql_settings['user'], password=mysql_settings['password'],
                  filter_dbs=mysql_database, ssl=False,
                  session_sqls=['SET @@session.wait_timeout=2700'])
    code, output, error = run('rust', config, '--discover')
    assert code == 0, error
    assert 'tapped' in [s['stream'] for s in json.loads(output)['streams']]
    code, _, error = run('rust', dict(config, session_sqls=['SET @@session.no_such=1']),
                         '--discover')
    assert code != 0
    assert 'no_such' in error
    code, _, error = run('rust', dict(config, filter_dbs=f'{mysql_database},other'),
                         '--discover')
    assert code != 0 and 'filter_dbs names 2 databases' in error
