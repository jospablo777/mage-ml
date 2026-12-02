"""
Self-healing of the Rust Singer programs (ADR-0050) against the Python ones: PostgreSQL ends
the program's connection in the middle of its work, as a failover or a restart does. The
Rust destination writes the batch again on a new connection, every row once; the Rust
source continues after its last written row, its output the same as an uninterrupted
read's. The Python programs fail on the same fault.
"""
import json
import subprocess
import sys
import threading
import time

import psycopg2

from integration_tests.postgres.test_integrations import SOURCE, discover, select
from integration_tests.postgres.test_singer_destination_parity import (
    DESTINATION,
    config_for,
    record,
    schema_line,
    singer_binary,
    state,
)

FAST_RETRIES = dict(MAGE_SINGER_RETRY_SECONDS='0.2', MAGE_SINGER_RETRIES='5')


def kill_when(postgres_settings, query_prefix, stop, killed, times=1, after_ms=0,
              application=None):
    """Ends the connection of `application` running a query that starts with `query_prefix`
    (and has run for `after_ms`), `times` times. Tests run in parallel: the application name
    keeps the kill to this test's program."""
    watcher = psycopg2.connect(application_name='singer-resilience-watcher',
                               **postgres_settings)
    watcher.autocommit = True
    try:
        while not stop.is_set() and killed[0] < times:
            with watcher.cursor() as cursor:
                cursor.execute(
                    "SELECT pid FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                    "AND state = 'active' AND query LIKE %s "
                    "AND application_name = %s "
                    "AND now() - query_start >= %s * interval '1 millisecond'",
                    (query_prefix + '%', application, after_ms),
                )
                pids = [row[0] for row in cursor.fetchall()]
                for pid in pids:
                    cursor.execute('SELECT pg_terminate_backend(%s)', (pid,))
                    killed[0] += 1
            time.sleep(0.01)
    finally:
        watcher.close()


def run_with_kills(command, postgres_settings, query_prefix, env=None, times=1, after_ms=0):
    import os
    import uuid

    application = f'singer-resilience-{uuid.uuid4().hex[:8]}'
    env = dict(env or os.environ, PGAPPNAME=application)
    stop, killed = threading.Event(), [0]
    watcher = threading.Thread(target=kill_when, args=(
        postgres_settings, query_prefix, stop, killed, times, after_ms, application))
    watcher.start()
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=600,
                                env=env)
    finally:
        stop.set()
        watcher.join()
    return result, killed[0]


def environment(**extra):
    import os

    return dict(os.environ, **FAST_RETRIES, **extra)


ROWS = 200_000


def destination_input(tmp_path):
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['null', 'string']}},
                         key_properties=['id'], unique_constraints=['id'],
                         unique_conflict_method='UPDATE')]
    lines += [record('s', id=i, v='x' * 100) for i in range(ROWS)]
    lines.append(state('s', id=ROWS - 1))
    path = tmp_path / 'input.jsonl'
    path.write_text('\n'.join(lines) + '\n')
    return path


def test_the_rust_destination_writes_again_after_a_lost_connection(
    postgres_settings, pg, schema, tmp_path,
):
    path = destination_input(tmp_path)
    state_path = tmp_path / 'state.json'
    config = json.dumps(config_for(postgres_settings, schema, 'healed'))
    command = [str(singer_binary()), 'singer', 'destination', 'postgresql', '--config_json',
               config, '--input_file_path', str(path), '--state', str(state_path),
               '--log_to_stdout', '1']
    # Twice: the first COPY, then the retry's.
    result, killed = run_with_kills(command, postgres_settings, 'COPY', environment(), times=2)
    assert killed == 2, result.stdout[-2000:]
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
    assert 'tried again in 0.2 s (retry 1 of 5)' in result.stdout
    assert 'written after 2 retries' in result.stdout
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT id) FROM "{schema}"."healed"')
        assert cursor.fetchone() == (ROWS, ROWS)
    pg.rollback()
    assert json.loads(state_path.read_text()) == {'bookmarks': {'s': {'id': ROWS - 1}}}


def test_the_python_destination_fails_on_the_same_fault(postgres_settings, schema, tmp_path):
    path = destination_input(tmp_path)
    config = json.dumps(config_for(postgres_settings, schema, 'broken'))
    command = [sys.executable, str(DESTINATION), '--config_json', config, '--input_file_path',
               str(path), '--state', str(tmp_path / 'state.json')]
    result, killed = run_with_kills(command, postgres_settings, 'WITH insert_rows_and_count')
    assert killed >= 1
    assert result.returncode != 0


def source_command(program, config, catalog_path, output=None):
    arguments = ['--config', str(config), '--catalog', str(catalog_path)]
    if program == 'python':
        return [sys.executable, str(SOURCE), *arguments]
    command = [str(singer_binary()), 'singer', 'source', 'postgresql', *arguments,
               '--log_to_stdout', '1']
    return command + (['--output_file_path', str(output)] if output else [])


def test_the_rust_source_continues_after_a_lost_connection(
    postgres_settings, pg, schema, tmp_path,
):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.big (id bigint PRIMARY KEY, v text)')
        cursor.execute(f"INSERT INTO {schema}.big SELECT n, repeat('y', 200) || n "
                       f'FROM generate_series(1, {ROWS}) n')
    pg.commit()
    config, catalog = discover(postgres_settings, schema, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='big')
    whole = tmp_path / 'whole.jsonl'
    subprocess.run(source_command('rust', config, catalog_path, whole), check=True,
                   capture_output=True, timeout=600)
    healed = tmp_path / 'healed.jsonl'
    result, killed = run_with_kills(
        source_command('rust', config, catalog_path, healed), postgres_settings, 'COPY',
        environment(), times=2)
    assert killed == 2
    assert result.returncode == 0, result.stdout[-3000:]
    assert 'continues in 0.2 s' in result.stdout
    assert healed.read_bytes() == whole.read_bytes()

    # The Python source in one page, killed while the page is on its way.
    one_page = tmp_path / 'one_page.json'
    one_page.write_text(json.dumps(dict(json.loads(config.read_text()),
                                        batch_fetch_limit=ROWS)))
    python, killed = run_with_kills(source_command('python', one_page, catalog_path),
                                    postgres_settings, 'SELECT', after_ms=50)
    assert killed == 1
    assert python.returncode != 0
