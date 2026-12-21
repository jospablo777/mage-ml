"""
The MySQL Singer source (`mage-service singer source mysql`, ADR-0050) against what
MageML's Python source wrote for the same catalog, state and query (recorded in
singer_expected/mysql_source.json while it existed): every SCHEMA, RECORD and STATE line,
its keys sorted and its numbers as their text. The every-type dataset, a table of odd
values, incremental bookmarks, a batch with a filter, a column subset; the source
continues after a lost connection, where the Python one failed.
"""
import json
import os
import subprocess
import sys
import threading
import time

from integration_tests.mysql import test_integrations
from integration_tests.mysql.test_integrations import (
    SOURCE,
    select,
    singer_binary,
)
from integration_tests.singer_expected import (
    expected,
    lines_digest,
    without_intended_differences,
)


def discover(mysql_settings, mysql_database, tmp_path):
    """The engine's catalog as the recordings' catalogs were: without the exact-number
    format (L-206) and a bigint unsigned's maximum (L-296), which discovery adds on purpose."""
    config, catalog = test_integrations.discover(mysql_settings, mysql_database, tmp_path)
    return config, without_intended_differences(catalog)


def command(program, config_path, catalog_path, state=None, query=None, output=None):
    arguments = ['--config', str(config_path), '--catalog', str(catalog_path)]
    if state is not None:
        arguments += ['--state_json', json.dumps(state)]
    if query is not None:
        arguments += ['--query_json', json.dumps(query)]
    if program == 'python':
        return [sys.executable, str(SOURCE), *arguments]
    arguments += ['--log_to_stdout', '1']
    if output is not None:
        arguments += ['--output_file_path', str(output)]
    return [str(singer_binary()), 'singer', 'source', 'mysql', *arguments]


def data_lines(text):
    return [
        line for line in text.splitlines()
        if line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"'))
    ]


def run(program, config_path, catalog_path, **options):
    """The source's data lines (not its logs), its exit code and its output."""
    result = subprocess.run(command(program, config_path, catalog_path, **options),
                            capture_output=True, text=True, timeout=600)
    return (result.returncode, data_lines(result.stdout),
            result.stdout[-3000:] + result.stderr[-3000:])


def check(key, config_path, catalog_path, rows=None, **options):
    """The engine's lines, as the Python source wrote them; the engine's lines."""
    def lines(program):
        code, found, output = run(program, config_path, catalog_path, **options)
        assert code == 0, output
        return dict(lines=lines_digest(found),
                    records=sum(1 for line in found if '"RECORD"' in line[:20]))

    want = expected('mysql_source', key, lambda: lines('python'))
    got = lines('rust')
    assert got == want
    if rows is not None:
        assert got['records'] == rows
    return run('rust', config_path, catalog_path, **options)


def test_the_every_type_dataset(mysql_settings, my, mysql_source, mysql_database, tmp_path):
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path)
    rows = None
    with my.cursor() as cursor:
        cursor.execute('SELECT COUNT(*) FROM src')
        rows = cursor.fetchone()[0]
    check('types_dataset', config, catalog_path, rows=rows)


ODD_TABLE = """
CREATE TABLE odd (
  id int PRIMARY KEY, ti tinyint, tib tinyint(1), bu bigint unsigned, d decimal(10,2),
  dz decimal(30,10), dbig decimal(65,30), f float, db double, b9 bit(9), b64 bit(64),
  y year, dt date, dtm datetime, dtm6 datetime(6), ts timestamp(3) NULL, tm time,
  tm6 time(6), ch char(5), vc varchar(40), tx text, bn binary(4), vb varbinary(10),
  bl blob, en enum('a','b'), st set('z','y','a'), js json,
  vbin varchar(10) COLLATE utf8mb4_bin
)"""

ODD_ROWS = [
    "(1, -128, 1, 18446744073709551615, -12.50, 0.0000001000, "
    "1.000000000000000000000000000001, 3.4e38, 1e16, b'100000001', "
    "b'1111111111111111111111111111111111111111111111111111111111111111', 2155, "
    "'9999-12-31', '1000-01-01 00:00:00', '2026-01-02 03:04:05.000001', "
    "'2038-01-19 03:14:07.999', '-838:59:59', '838:59:59', 'ab', 'Zürich 🚀', "
    "'it''s \\\\\\\\ tab\\\\t nl\\\\n \"q\"', x'00ff1000', x'c3a9', x'e29c93', 'b', 'a,z', "
    "'{\"b\": 1.10, \"a\": [1, \"z\"], \"big\": 123456789012345678901234567890}', 'Bin')",
    "(2, 0, 0, 0, 0, 0, 0, 0.1, 0.30000000000000004, b'0', b'0', 1901, '0000-00-00', "
    "'0000-00-00 00:00:00', '2026-01-02 00:00:00', NULL, '00:00:00', '-00:00:00.000001', "
    "'', '', '', x'61626364', x'', x'ff', 'a', '', 'null', '')",
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, -1.5e-7, -0.0, NULL, NULL, 0, '2026-00-00', "
    "'2026-02-30 10:00:00', NULL, '1970-01-01 00:00:01', '-01:02:03.5', '12:00:00.5', "
    "NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'y', '[1, 2.5, \"t\", {\"k\": null}]', NULL)",
]


def test_a_table_of_odd_values(mysql_settings, my, mysql_database, tmp_path):
    with my.cursor() as cursor:
        cursor.execute("SET SESSION sql_mode = 'ALLOW_INVALID_DATES'")
        cursor.execute(ODD_TABLE)
        for row in ODD_ROWS:
            cursor.execute(f'INSERT INTO odd VALUES {row}')
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='odd')
    check('odd', config, catalog_path, rows=3)


def events(my, rows=5000):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE events (id bigint PRIMARY KEY, name varchar(40), '
                       'updated_at datetime(6))')
        cursor.execute(
            'INSERT INTO events WITH RECURSIVE n (i) AS '
            f'(SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) '
            "SELECT i, CONCAT('row ', i), "
            "TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i MINUTE FROM n"
        )


def test_incremental_bookmarks_batches_and_filters(mysql_settings, my, mysql_database,
                                                    tmp_path):
    with my.cursor() as cursor:
        cursor.execute('SET SESSION cte_max_recursion_depth = 100000')
    events(my)
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='events',
                          replication_method='INCREMENTAL', replication_key='updated_at')
    # From a bookmark: a STATE line follows each record.
    bookmark = {'bookmarks': {'events': {'updated_at': '2026-01-03T00:00:00'}}}
    check('from_bookmark', config, catalog_path, state=bookmark)
    # A batch of a run: its rows only.
    check('batch', config, catalog_path, query={'_offset': 1000, '_limit': 700},
                rows=700)
    # A filter on a column, with a quote and a backslash in its value.
    check('filter_quoted', config, catalog_path, query={'name': "row 7'\\"}, rows=0)
    check('filter', config, catalog_path, query={'name': 'row 7'}, rows=1)


def test_a_column_subset(mysql_settings, my, mysql_database, tmp_path):
    events(my, rows=500)
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'events']
    for metadata in catalog['streams'][0]['metadata']:
        metadata['metadata']['selected'] = metadata['breadcrumb'] != ['properties', 'name']
    catalog['streams'][0]['replication_method'] = 'FULL_TABLE'
    path = tmp_path / 'subset.json'
    path.write_text(json.dumps(catalog))
    rust = check('subset', config, path, rows=500)
    assert '"name"' not in rust[1][1]


def test_an_ssh_tunnel_without_its_bastion_fails_clearly(mysql_settings, my, mysql_database,
                                                        tmp_path):
    events(my, rows=5)
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='events')
    tunnel = tmp_path / 'tunnel.json'
    tunnel.write_text(json.dumps(dict(json.loads(config.read_text()),
                                      connection_method='ssh_tunnel')))
    code, _, output = run('rust', tunnel, catalog_path)
    assert code != 0
    assert 'connection_method ssh_tunnel needs ssh_host' in output, output


def kill_when(mysql_settings, table, stop, killed, times, after_ms):
    """Ends the connection reading `table` (once it has run `after_ms`), `times` times."""
    import mysql.connector

    watcher = mysql.connector.connect(**mysql_settings)
    watcher.autocommit = True
    try:
        while not stop.is_set() and killed[0] < times:
            with watcher.cursor() as cursor:
                cursor.execute(
                    'SELECT id FROM information_schema.processlist '
                    'WHERE id <> CONNECTION_ID() AND command = %s AND info LIKE %s '
                    'AND time * 1000 >= %s',
                    ('Query', f'SELECT%FROM%{table}%', after_ms),
                )
                for (pid,) in cursor.fetchall():
                    try:
                        cursor.execute(f'KILL CONNECTION {int(pid)}')
                        killed[0] += 1
                    except mysql.connector.Error:
                        pass
            time.sleep(0.01)
    finally:
        watcher.close()


def run_with_kills(cmd, mysql_settings, table, times=1, after_ms=0):
    env = dict(os.environ, MAGE_SINGER_RETRY_SECONDS='0.2', MAGE_SINGER_RETRIES='5')
    stop, killed = threading.Event(), [0]
    watcher = threading.Thread(target=kill_when, args=(
        mysql_settings, table, stop, killed, times, after_ms))
    watcher.start()
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=600, env=env)
    finally:
        stop.set()
        watcher.join()
    return result, killed[0]


ROWS = 200_000


def test_the_rust_source_continues_after_a_lost_connection(mysql_settings, my,
                                                           mysql_database, tmp_path):
    with my.cursor() as cursor:
        cursor.execute('SET SESSION cte_max_recursion_depth = 1000000')
        cursor.execute('CREATE TABLE big (id bigint PRIMARY KEY, v text)')
        cursor.execute(
            'INSERT INTO big WITH RECURSIVE n (i) AS '
            f'(SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS}) '
            "SELECT i, CONCAT(REPEAT('y', 200), i) FROM n"
        )
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='big')
    whole = tmp_path / 'whole.jsonl'
    subprocess.run(command('rust', config, catalog_path, output=whole), check=True,
                   capture_output=True, timeout=600)
    healed = tmp_path / 'healed.jsonl'
    result, killed = run_with_kills(command('rust', config, catalog_path, output=healed),
                                    mysql_settings, 'big', times=2)
    assert killed == 2
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'continues in 0.2 s' in result.stdout
    assert healed.read_bytes() == whole.read_bytes()
    # The Python source failed when its page's connection was killed.


def test_connection_arguments_are_taken_as_python_takes_them(mysql_settings, my,
                                                             mysql_database, tmp_path):
    """conn_kwargs ran on Python only; the engine takes mysql-connector's TLS, timeout and
    time zone arguments: TIMESTAMP values read in the session's zone, as in Python."""
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE src (id int PRIMARY KEY, at timestamp(3) NULL, '
                       'dt datetime)')
        cursor.execute("INSERT INTO src VALUES (1, '2026-01-01 00:00:00.123', "
                       "'2026-01-01 00:00:00'), (2, NULL, NULL)")
    config_path, catalog = discover(mysql_settings, mysql_database, tmp_path)
    config = json.loads(config_path.read_text())
    config['conn_kwargs'] = dict(time_zone='+02:00', ssl_disabled=True, connection_timeout=20,
                                 charset='utf8mb4')
    config_path.write_text(json.dumps(config))
    catalog_path = select(catalog, tmp_path)
    rust = check('conn_kwargs', config_path, catalog_path, rows=2)

    def at(lines):
        record = next(json.loads(line) for line in lines if '"RECORD"' in line[:20])
        return record['record']['at']

    zoned = at(rust[1])
    del config['conn_kwargs']
    config_path.write_text(json.dumps(config))
    utc = at(run('rust', config_path, catalog_path)[1])
    hours = lambda text: int(text[11:13])  # noqa: E731
    assert (hours(zoned) - hours(utc)) % 24 == 2, (zoned, utc)

    # An argument the engine does not take is refused by name, not ignored.
    config['conn_kwargs'] = dict(raw=True)
    config_path.write_text(json.dumps(config))
    code, _, output = run('rust', config_path, catalog_path)
    assert code != 0 and 'raw is not taken: it returns undecoded bytes' in output, output
