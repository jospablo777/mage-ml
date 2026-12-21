"""
LOG_BASED PostgreSQL streams on the engine (`mage-service singer source postgresql`)
against what MageML's Python source wrote for the same tables and changes (recorded in
singer_expected/postgresql_log_based.json): the first sync's rows and its log position,
then the changes read from the slot: inserts, updates whose large values the log leaves out,
a key that changes, deletes, with REPLICA IDENTITY DEFAULT and FULL, and the changes the
stream must not read (another table, the same table name in another schema). Log positions
and deletion times change from run to run: they are compared by their order and presence.
"""
import json
import re
import subprocess
import sys
import uuid

import pytest

from integration_tests.postgres.test_integrations import SOURCE, connection_config
from integration_tests.postgres.test_singer_destination_parity import singer_binary
from integration_tests.singer_expected import expected, without_intended_differences


@pytest.fixture
def replication(pg, schema):
    """A publication of the schema's tables and a pgoutput slot, dropped after the test."""
    name = f'it_{uuid.uuid4().hex[:10]}'
    yield dict(replication_slot=f'{name}_slot', publication_name=f'{name}_pub')
    pg.rollback()
    with pg.cursor() as cursor:
        cursor.execute('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots '
                       'WHERE slot_name = %s AND NOT active', (f'{name}_slot',))
        cursor.execute(f'DROP PUBLICATION IF EXISTS {name}_pub')
    pg.commit()


def start(pg, schema, replication, tables):
    pg.commit()
    with pg.cursor() as cursor:
        cursor.execute(f"CREATE PUBLICATION {replication['publication_name']} FOR TABLE "
                       + ', '.join(f'{schema}.{t}' for t in tables))
    pg.commit()
    # A slot is made in a transaction that has written nothing.
    with pg.cursor() as cursor:
        cursor.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
                       (replication['replication_slot'],))
    pg.commit()


def run(program, config, catalog, state, tmp_path):
    folder = tmp_path / f'{program}_{uuid.uuid4().hex[:6]}'
    folder.mkdir()
    catalog_path = folder / 'catalog.json'
    catalog_path.write_text(json.dumps(catalog))
    arguments = ['--config_json', json.dumps(config), '--catalog', str(catalog_path)]
    if state is not None:
        (folder / 'state.json').write_text(json.dumps(state))
        arguments += ['--state', str(folder / 'state.json')]
    head = ([sys.executable, str(SOURCE)] if program == 'python'
            else [str(singer_binary()), 'singer', 'source', 'postgresql'])
    result = subprocess.run([*head, *arguments], capture_output=True, text=True, timeout=300)
    assert result.returncode == 0, result.stderr[-3000:]
    return [json.loads(line) for line in result.stdout.splitlines()
            if line.startswith('{"type": "')]


def discover(config, tables, tmp_path, **settings):
    result = subprocess.run([str(singer_binary()), 'singer', 'source', 'postgresql',
                             '--config_json', json.dumps(config), '--discover'],
                            capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr[-3000:]
    catalog = json.loads(result.stdout)
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] in tables]
    for stream in catalog['streams']:
        stream.update(replication_method='LOG_BASED', **settings)
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    # As the recordings' catalogs: without the exact-number format (L-206).
    return without_intended_differences(catalog)


def last_state(messages):
    states = [m['value'] for m in messages if m['type'] == 'STATE']
    return states[-1] if states else None


def normalized(messages, start):
    """The messages with each log position as its rank among them (0: the run's start),
    and deletion times as whether there is one."""
    positions = sorted({m['record']['lsn'] for m in messages
                        if m['type'] == 'RECORD' and m['record'].get('lsn')})
    rank = {start: 0, **{p: i + 1 for i, p in enumerate(positions)}}
    out = []
    for message in messages:
        message = json.loads(json.dumps(message))
        if message['type'] == 'RECORD':
            record = message['record']
            if record.get('lsn') is not None:
                record['lsn'] = rank[record['lsn']]
            if record.get('_mage_deleted_at') is not None:
                assert re.fullmatch(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{6}',
                                    record['_mage_deleted_at'])
                record['_mage_deleted_at'] = '<deleted>'
        elif message['type'] == 'STATE':
            for bookmark in message['value'].get('bookmarks', {}).values():
                if bookmark.get('lsn') is not None:
                    bookmark['lsn'] = rank.get(bookmark['lsn'], '<position>')
        out.append(message)
    return out


def both(key, config, catalog, state, tmp_path, start=None, differs=None):
    """The engine's messages, as the Python source wrote them (less what `differs` takes
    out where the engine differs on purpose); the engine's last state."""
    def python():
        return normalized(run('python', config, catalog, state, tmp_path), start)

    want = expected('postgresql_log_based', key, python)
    if differs:
        want = differs(want)
    rust = run('rust', config, catalog, state, tmp_path)
    assert normalized(rust, start) == want
    return last_state(rust)


def without_updates_as_deletes(messages, key='id'):
    """Python's messages less the deletes (and their STATE lines) it wrote for updates that
    kept the key: with REPLICA IDENTITY FULL every column is the identity, which Python took
    for the key (I-705)."""
    out = []
    for index, message in enumerate(messages):
        if message['type'] == 'RECORD' and message['record']['_mage_deleted_at']:
            following = [m for m in messages[index + 1:] if m['type'] == 'RECORD'][:1]
            if following and following[0]['record']['lsn'] == message['record']['lsn'] \
                    and following[0]['record'][key] == message['record'][key]:
                out.append(None)
                continue
        if message['type'] == 'STATE' and out and out[-1] is None:
            out[-1] = 'skip'
            continue
        out.append(message)
    return [m for m in out if isinstance(m, dict)]


TABLE = """
CREATE TABLE {schema}.items (id bigint PRIMARY KEY, name text, price numeric(10, 2),
  at timestamptz, tags text[], doc jsonb, big text);
CREATE TABLE {schema}.other (id int PRIMARY KEY, v text);
INSERT INTO {schema}.items VALUES
  (1, 'a', 1.50, '2026-01-01T00:00:00Z', '{{x,y}}', '{{"k": 1}}', repeat('z', 5000)),
  (2, 'b', NULL, NULL, NULL, NULL, 'small');
"""

CHANGES = """
INSERT INTO {schema}.items VALUES (3, 'c', 3.25, '2026-02-02T10:00:00+02:00', '{{}}',
  '[1, 2]', 'new');
UPDATE {schema}.items SET name = 'a2' WHERE id = 1;
UPDATE {schema}.items SET id = 20 WHERE id = 2;
DELETE FROM {schema}.items WHERE id = 3;
INSERT INTO {schema}.other VALUES (1, 'not read');
INSERT INTO {other}.items (id, name) VALUES (99, 'another schema');
"""


def test_a_first_sync_then_its_changes(pg, schema, postgres_settings, replication, tmp_path):
    other = f'{schema}_x'
    with pg.cursor() as cursor:
        cursor.execute(TABLE.format(schema=schema))
        cursor.execute(f'CREATE SCHEMA {other}; CREATE TABLE {other}.items (id bigint '
                       'PRIMARY KEY, name text)')
    pg.commit()
    start(pg, schema, replication, ['items', 'other'])
    with pg.cursor() as cursor:
        cursor.execute(f"ALTER PUBLICATION {replication['publication_name']} ADD TABLE "
                       f'{other}.items')
    pg.commit()
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['items'], tmp_path)
    state = both('first_sync', config, catalog, None, tmp_path)
    with pg.cursor() as cursor:
        cursor.execute(CHANGES.format(schema=schema, other=other))
    pg.commit()
    after = state['bookmarks']['items']['lsn']
    final = both('changes', config, catalog, state, tmp_path, start=after)
    # Nothing new: no records, and the bookmark stays where it was.
    assert both('no_changes', config, catalog, final, tmp_path,
                start=final['bookmarks']['items']['lsn']) is None
    with pg.cursor() as cursor:
        cursor.execute(f'DROP SCHEMA {other} CASCADE')
    pg.commit()


def test_replica_identity_full_and_an_initial_incremental_read(pg, schema, postgres_settings,
                                                               replication, tmp_path):
    with pg.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE {schema}.full_rows (id int PRIMARY KEY, v text, big text,
              updated_at timestamp);
            ALTER TABLE {schema}.full_rows REPLICA IDENTITY FULL;
            INSERT INTO {schema}.full_rows VALUES (1, 'one', repeat('q', 4000),
              '2026-01-01'), (2, 'two', 'b', '2026-01-02');
        """)
    pg.commit()
    start(pg, schema, replication, ['full_rows'])
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['full_rows'], tmp_path, replication_key='updated_at')
    state = both('incremental_first_sync', config, catalog, None, tmp_path)
    with pg.cursor() as cursor:
        cursor.execute(f"""
            UPDATE {schema}.full_rows SET v = 'uno' WHERE id = 1;
            UPDATE {schema}.full_rows SET id = 10 WHERE id = 1;
            DELETE FROM {schema}.full_rows WHERE id = 2;
        """)
    pg.commit()
    both('full_identity_changes', config, catalog, state, tmp_path,
         start=state['bookmarks']['full_rows']['lsn'], differs=without_updates_as_deletes)


def test_a_key_change_keeps_an_unchanged_large_value(pg, schema, postgres_settings,
                                                    replication, tmp_path):
    """With REPLICA IDENTITY DEFAULT, Python took the large value from the old key's row,
    which holds only the key, and wrote null over it (I-704)."""
    with pg.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE {schema}.keyed (id int PRIMARY KEY, big text);
            INSERT INTO {schema}.keyed VALUES (1, repeat('w', 6000));
        """)
    pg.commit()
    start(pg, schema, replication, ['keyed'])
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['keyed'], tmp_path)
    state = last_state(run('rust', config, catalog, None, tmp_path))
    with pg.cursor() as cursor:
        cursor.execute(f'UPDATE {schema}.keyed SET id = 2 WHERE id = 1')
    pg.commit()
    records = [m['record'] for m in run('rust', config, catalog, state, tmp_path)
               if m['type'] == 'RECORD']
    assert [(r['id'], r['big'] and len(r['big']), r['_mage_deleted_at'] is not None)
            for r in records] == [(1, None, True), (2, 6000, False)]


def test_counts_and_a_missing_slot(pg, schema, postgres_settings, replication, tmp_path):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.counted (id int PRIMARY KEY); INSERT INTO '
                       f'{schema}.counted SELECT generate_series(1, 7)')
    pg.commit()
    start(pg, schema, replication, ['counted'])
    config = connection_config(postgres_settings, schema, **replication)
    catalog = discover(config, ['counted'], tmp_path)
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))

    def count(state):
        arguments = ['--config_json', json.dumps(config), '--catalog', str(path),
                     '--count_records']
        if state:
            (tmp_path / 'state.json').write_text(json.dumps(state))
            arguments += ['--state', str(tmp_path / 'state.json')]
        result = subprocess.run([str(singer_binary()), 'singer', 'source', 'postgresql',
                                 *arguments], capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)[0]['count']

    # The first sync counts the table's rows; a read of the log counts 1, as Python.
    assert count(None) == 7
    assert count({'bookmarks': {'counted': {'lsn': 100}}}) == 1
    missing = dict(config, replication_slot='no_such_slot')
    result = subprocess.run(
        [str(singer_binary()), 'singer', 'source', 'postgresql', '--config_json',
         json.dumps(missing), '--catalog', str(path), '--state', str(tmp_path / 'state.json')],
        capture_output=True, text=True, timeout=60)
    assert result.returncode != 0
    assert 'Unable to start replication with logical replication slot no_such_slot' in \
        result.stderr, result.stderr


def test_a_pipeline_copies_the_table_then_its_changes(
    mage_project, pg, schema, postgres_settings, replication, tmp_path, monkeypatch,
):
    """docs/guides/postgres-log-based.mdx, run by Mage as its scheduler runs it: the first
    run copies the table, the next applies the changes read from the log, a deleted row kept
    with its _mage_deleted_at."""
    import textwrap

    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    target = f'{schema}_copy'
    with pg.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE {schema}.orders (id int PRIMARY KEY, note text, big text);
            INSERT INTO {schema}.orders SELECT n, 'n' || n, repeat('b', 3000)
              FROM generate_series(1, 50) n;
            CREATE SCHEMA {target};
        """)
    pg.commit()
    start(pg, schema, replication, ['orders'])
    monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['orders'], tmp_path)
    for stream in catalog['streams']:
        stream['destination_table'] = 'orders'
    name = f'log_based_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                               repo_path=mage_project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)
    source = Block.create(f'{name}_source', 'data_loader', mage_project, language='yaml')
    with open(source.file_path, 'w') as file:
        file.write('source: postgresql\nconfig:\n' + textwrap.indent(
            '\n'.join(f'{k}: {json.dumps(v)}' for k, v in config.items()), '  ') + '\n')
    destination = Block.create(f'{name}_destination', 'data_exporter', mage_project,
                               language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write('destination: postgresql\nconfig:\n' + textwrap.indent(
            '\n'.join(f'{k}: {json.dumps(v)}' for k, v in dict(
                connection_config(postgres_settings, target)).items()), '  ') + '\n')
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])

    def copied():
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT id, note, length(big), _mage_deleted_at IS NOT NULL '
                           f'FROM {target}.orders ORDER BY id')
            rows = cursor.fetchall()
        pg.commit()
        return rows

    run_integration_pipeline(pipeline.uuid)
    assert copied() == [(n, f'n{n}', 3000, False) for n in range(1, 51)]

    with pg.cursor() as cursor:
        cursor.execute(f"""
            UPDATE {schema}.orders SET note = 'changed' WHERE id = 1;
            DELETE FROM {schema}.orders WHERE id = 2;
            INSERT INTO {schema}.orders VALUES (51, 'new', 'x');
        """)
    pg.commit()
    run = run_integration_pipeline(pipeline.uuid)
    logs = '\n'.join(str(block_run.logs) for block_run in run.block_runs
                     if '_source' in block_run.block_uuid)
    assert 'Read the log up to' in logs
    rows = {row[0]: row[1:] for row in copied()}
    assert rows[1] == ('changed', 3000, False)
    assert rows[2] == ('n2', 3000, True)
    assert rows[51] == ('new', 1, False)
    assert len(rows) == 51


def test_a_lost_replication_connection_continues_after_the_last_change(
    pg, schema, postgres_settings, replication, tmp_path,
):
    """The walsender is terminated while the changes are read: the read starts again after
    the last change written, so each change is written once (Python failed the sync)."""
    import threading
    import time

    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.many (id int PRIMARY KEY, v text)')
    pg.commit()
    start(pg, schema, replication, ['many'])
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['many'], tmp_path)
    state = last_state(run('rust', config, catalog, None, tmp_path))
    with pg.cursor() as cursor:
        cursor.execute(f"INSERT INTO {schema}.many SELECT n, repeat('v', 50) "
                       'FROM generate_series(1, 300000) n')
    pg.commit()
    killed = []

    def kill():
        import psycopg2

        connection = psycopg2.connect(
            host=postgres_settings['host'], port=postgres_settings['port'],
            dbname=postgres_settings['dbname'], user=postgres_settings['user'],
            password=postgres_settings['password'])
        connection.autocommit = True
        deadline = time.monotonic() + 60
        with connection.cursor() as cursor:
            while time.monotonic() < deadline:
                cursor.execute('SELECT active_pid FROM pg_replication_slots WHERE slot_name '
                               "= %s AND active", (replication['replication_slot'],))
                row = cursor.fetchone()
                if row:
                    time.sleep(0.5)
                    cursor.execute('SELECT pg_terminate_backend(%s)', (row[0],))
                    killed.append(row[0])
                    break
                time.sleep(0.02)
        connection.close()

    killer = threading.Thread(target=kill)
    killer.start()
    folder = tmp_path / 'healed'
    folder.mkdir()
    (folder / 'catalog.json').write_text(json.dumps(catalog))
    (folder / 'state.json').write_text(json.dumps(state))
    result = subprocess.run(
        [str(singer_binary()), 'singer', 'source', 'postgresql', '--config_json',
         json.dumps(config), '--catalog', str(folder / 'catalog.json'), '--state',
         str(folder / 'state.json'), '--log_to_stdout', '1'],
        capture_output=True, text=True, timeout=600,
        env=dict(__import__('os').environ, MAGE_SINGER_RETRY_SECONDS='0.2'))
    killer.join()
    assert killed, 'the walsender was not found'
    assert result.returncode == 0, result.stderr[-3000:]
    ids = [json.loads(line)['record']['id'] for line in result.stdout.splitlines()
           if line.startswith('{"type": "RECORD"')]
    assert 'continues in' in result.stdout, 'the read was not cut'
    assert sorted(ids) == list(range(1, 300001))



def test_a_sync_waits_for_changes_the_server_is_still_sending(
    pg, schema, postgres_settings, replication, tmp_path, toxiproxy_url,
):
    """
    The poll window stopped a sync whose changes had not arrived within it, though its marker
    said the server had more to send: PostgreSQL decodes a transaction whole before sending
    any of it, again for each connection, so a transaction slower to decode than the window
    was never read (CI on cf6f2458b read 0 of 300,000 changes). Here the changes come at
    1 KB a second, each of 3 KB, against a 1 s window.
    """
    from integration_tests.network_cut import proxied

    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.slow (id int PRIMARY KEY, v text)')
    pg.commit()
    start(pg, schema, replication, ['slow'])
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=1,
                               **replication)
    catalog = discover(config, ['slow'], tmp_path)
    state = last_state(run('rust', config, catalog, None, tmp_path))
    with pg.cursor() as cursor:
        cursor.execute(f"INSERT INTO {schema}.slow SELECT n, repeat('v', 3000) "
                       'FROM generate_series(1, 5) n')
    pg.commit()

    with proxied(toxiproxy_url, 'postgres:5432', rate_kb=1) as (_proxy, host, port):
        messages = run('rust', dict(config, host=host, port=port), catalog, state, tmp_path)

    ids = [m['record']['id'] for m in messages if m['type'] == 'RECORD']
    assert sorted(ids) == list(range(1, 6))

def run_engine(config, catalog, state, tmp_path):
    """The engine's run whatever it ends with: its exit code, messages and errors."""
    folder = tmp_path / f'rust_{uuid.uuid4().hex[:6]}'
    folder.mkdir()
    (folder / 'catalog.json').write_text(json.dumps(catalog))
    (folder / 'state.json').write_text(json.dumps(state))
    result = subprocess.run(
        [str(singer_binary()), 'singer', 'source', 'postgresql', '--config_json',
         json.dumps(config), '--catalog', str(folder / 'catalog.json'), '--state',
         str(folder / 'state.json')], capture_output=True, text=True, timeout=300)
    messages = [json.loads(line) for line in result.stdout.splitlines()
                if line.startswith('{"type": "')]
    return result.returncode, messages, result.stdout + result.stderr


@pytest.mark.parametrize('change', ['rename', 'drop'])
def test_a_table_renamed_or_dropped_stops_its_stream_instead_of_skipping_it(
        change, pg, schema, postgres_settings, replication, tmp_path):
    """Changes were matched to the stream by the table's name: after a rename the stream
    read nothing, without a word, and its bookmark went past the changes; after a drop it
    read nothing again and again. The run stops and says why; nothing is skipped."""
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.items (id bigint PRIMARY KEY, name text)')
        cursor.execute(f"INSERT INTO {schema}.items VALUES (1, 'first')")
    pg.commit()
    start(pg, schema, replication, ['items'])
    config = connection_config(postgres_settings, schema, logical_poll_total_seconds=5,
                               **replication)
    catalog = discover(config, ['items'], tmp_path)
    state = last_state(run('rust', config, catalog, None, tmp_path))
    with pg.cursor() as cursor:
        cursor.execute(f"INSERT INTO {schema}.items VALUES (10, 'before')")
    pg.commit()
    with pg.cursor() as cursor:
        if change == 'rename':
            cursor.execute(f'ALTER TABLE {schema}.items RENAME TO items_renamed')
            cursor.execute(f"INSERT INTO {schema}.items_renamed VALUES (11, 'after')")
        else:
            cursor.execute(f'DROP TABLE {schema}.items')
    pg.commit()
    code, messages, output = run_engine(config, catalog, state, tmp_path)
    assert code != 0, output[-3000:]
    if change == 'rename':
        assert f'renamed to {schema}.items_renamed' in output, output[-3000:]
        # The change before the rename is written; the one after it is not skipped past:
        # the bookmark stays before it, so the next run meets it again.
        ids = [m['record']['id'] for m in messages if m['type'] == 'RECORD']
        assert ids == [10], ids
    else:
        assert f'Table items is not in schema {schema}' in output, output[-3000:]
