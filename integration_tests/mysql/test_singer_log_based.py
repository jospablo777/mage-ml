"""
LOG_BASED MySQL streams on the engine (`mage-service singer source mysql`, I-835; MageML's
Python source refused them): the first sync reads the table and saves the binary log
position read before it; the next reads the changes after it from the binary log, up to
where the log ended when the read began. Every value a change carries is what a full read
of the same row gives (a FULL_TABLE sync is the reference); changes of another table or of
the same table name in another database are not read; a position the server no longer has
is refused by name.
"""
import json
import uuid

import mysql.connector
import pytest

from integration_tests.mysql.test_integrations import discover, select, sync

TABLE = """
CREATE TABLE items (
  id INT PRIMARY KEY,
  name VARCHAR(40) CHARACTER SET utf8mb4,
  legacy VARCHAR(20) CHARACTER SET latin1,
  big BIGINT UNSIGNED,
  flag TINYINT(1),
  price DECIMAL(10, 2),
  ratio FLOAT,
  score DOUBLE,
  day DATE,
  at DATETIME(3),
  stamp TIMESTAMP(6) NULL,
  span TIME,
  yr YEAR,
  bits BIT(5),
  size ENUM('s', 'm', 'l'),
  tags SET('a', 'b', 'c'),
  doc JSON,
  code BINARY(4),
  raw VARBINARY(10),
  body TEXT
)
"""

ROW = (
    "({id}, 'café \U0001f600', 'naïve €', 18446744073709551615, 1, 12.50, "
    "1.1, 2.5e-7, '2026-03-04', '2026-03-04 05:06:07.123', '2026-03-04 05:06:07.654321', "
    "'-25:30:00', 2026, b'10101', 'm', 'a,c', '{{\"bb\": [1, 2.5, 3.0], \"a\": \"x\"}}', "
    "x'0102', x'00ff', 'text')"
)
NULLS = '({id}, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, ' \
        'NULL, NULL, NULL, NULL, NULL, NULL, NULL)'


def records(messages, stream='items'):
    return [m['record'] for m in messages
            if m['type'] == 'RECORD' and m['stream'] == stream]


def states(messages):
    return [m['value'] for m in messages if m['type'] == 'STATE']


def full_read(config, catalog, tmp_path):
    """The table's rows as a FULL_TABLE sync reads them, by id."""
    folder = tmp_path / f'full_{uuid.uuid4().hex[:6]}'
    folder.mkdir()
    path = select(json.loads(json.dumps(catalog)), folder, stream='items')
    return {r['id']: r for r in records(sync(config, path))}


def log_sync(config, catalog_path, state, tmp_path):
    path = tmp_path / f'state_{uuid.uuid4().hex[:6]}.json'
    if state is None:
        return sync(config, catalog_path)
    path.write_text(json.dumps(state))
    return sync(config, catalog_path, path)


def test_a_first_sync_then_the_binary_logs_changes(mysql_settings, my, mysql_database,
                                                     tmp_path):
    other_database = f'{mysql_database}_x'
    with my.cursor() as cursor:
        cursor.execute(TABLE)
        cursor.execute('CREATE TABLE other (id INT PRIMARY KEY, v TEXT)')
        cursor.execute(f'INSERT INTO items VALUES {ROW.format(id=1)}, {NULLS.format(id=2)}')
        cursor.execute(f'CREATE DATABASE `{other_database}`')
        cursor.execute(f'CREATE TABLE `{other_database}`.items (id INT PRIMARY KEY)')
    try:
        config, catalog = discover(mysql_settings, mysql_database, tmp_path)
        reference = json.loads(json.dumps(catalog))
        catalog_path = select(catalog, tmp_path, stream='items',
                              replication_method='LOG_BASED')

        # The first sync: the table's rows, then the position to read the log from.
        first = log_sync(config, catalog_path, None, tmp_path)
        table = full_read(config, reference, tmp_path)
        got = {r['id']: r for r in records(first)}
        assert sorted(got) == [1, 2]
        for key, record in got.items():
            assert record.pop('_mage_deleted_at') is None
            assert record.pop('lsn') is None
            assert record == table[key]
        state = states(first)[-1]
        start = state['bookmarks']['items']['lsn']
        assert isinstance(start, int) and start > 1 << 32

        with my.cursor() as cursor:
            cursor.execute(f'INSERT INTO items VALUES {ROW.format(id=3)}, {NULLS.format(id=4)}')
            cursor.execute("UPDATE items SET name = 'renamed', price = 0.10 WHERE id = 1")
            cursor.execute('UPDATE items SET id = 20 WHERE id = 2')
            cursor.execute('DELETE FROM items WHERE id = 4')
            cursor.execute("INSERT INTO other VALUES (1, 'not read')")
            cursor.execute(f'INSERT INTO `{other_database}`.items VALUES (99)')

        changes = log_sync(config, catalog_path, state, tmp_path)
        table = full_read(config, reference, tmp_path)
        found = records(changes)
        assert [(r['id'], r['_mage_deleted_at'] is not None) for r in found] == [
            (3, False), (4, False), (1, False), (2, True), (20, False), (4, True),
        ]
        positions = [r['lsn'] for r in found]
        assert positions == sorted(positions) and positions[0] >= start
        # A change's values are a full read's: the latest change of each row left.
        latest = {}
        for record in found:
            deleted = record.pop('_mage_deleted_at')
            record.pop('lsn')
            if deleted:
                latest.pop(record['id'], None)
            else:
                latest[record['id']] = record
        assert latest == {key: table[key] for key in (1, 3, 20)}
        # A delete is the old row.
        assert found[3]['name'] is None and found[3]['id'] == 2
        # The read ends with a STATE of where it stopped, past every change.
        after = states(changes)[-1]['bookmarks']['items']['lsn']
        assert after > positions[-1]

        # Nothing new for the table: no records, and the bookmark moves only past other
        # tables' changes.
        with my.cursor() as cursor:
            cursor.execute("INSERT INTO other VALUES (2, 'still not read')")
        quiet = log_sync(config, catalog_path, states(changes)[-1], tmp_path)
        assert records(quiet) == []
        assert states(quiet)[-1]['bookmarks']['items']['lsn'] > after
        idle = log_sync(config, catalog_path, states(quiet)[-1], tmp_path)
        assert records(idle) == []
    finally:
        with my.cursor() as cursor:
            cursor.execute(f'DROP DATABASE IF EXISTS `{other_database}`')


def test_a_position_the_server_no_longer_has_is_refused(mysql_settings, my, mysql_database,
                                                         tmp_path):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE items (id INT PRIMARY KEY, v TEXT)')
        cursor.execute("INSERT INTO items VALUES (1, 'one')")
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='items', replication_method='LOG_BASED')
    with my.cursor() as cursor:
        cursor.execute("INSERT INTO items VALUES (2, 'two')")
    gone = {'bookmarks': {'items': {'lsn': (999_999 << 32) + 4}}}
    path = tmp_path / 'gone.json'
    path.write_text(json.dumps(gone))
    with pytest.raises(AssertionError, match='no longer has'):
        sync(config, catalog_path, path)


@pytest.fixture
def root(mysql_settings):
    connection = mysql.connector.connect(**mysql_settings)
    connection.autocommit = True
    yield connection
    connection.close()


def test_a_user_without_replication_privileges_is_told_what_to_grant(
        mysql_settings, my, mysql_database, root, tmp_path):
    user = f'it_{uuid.uuid4().hex[:8]}'
    with root.cursor() as cursor:
        cursor.execute(f"CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'")
        cursor.execute(f"GRANT SELECT ON `{mysql_database}`.* TO '{user}'@'%'")
    try:
        with my.cursor() as cursor:
            cursor.execute('CREATE TABLE items (id INT PRIMARY KEY)')
            cursor.execute('INSERT INTO items VALUES (1)')
        settings = dict(mysql_settings, user=user, password='pw')
        config, catalog = discover(settings, mysql_database, tmp_path)
        catalog_path = select(catalog, tmp_path, stream='items',
                              replication_method='LOG_BASED')
        with pytest.raises(AssertionError, match='REPLICATION'):
            sync(config, catalog_path)
    finally:
        with root.cursor() as cursor:
            cursor.execute(f"DROP USER '{user}'@'%'")


@pytest.mark.parametrize('zone', ['+02:00', 'Europe/Madrid'])
def test_timestamps_are_read_in_the_sessions_time_zone(mysql_settings, my, mysql_database,
                                                       tmp_path, zone):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE items (id INT PRIMARY KEY, stamp TIMESTAMP(3) NULL, '
                       'at DATETIME)')
        cursor.execute("INSERT INTO items VALUES (1, '2026-03-04 05:06:07.5', "
                       "'2026-03-04 05:06:07')")
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    settings = json.loads(config.read_text())
    config.write_text(json.dumps(dict(settings, conn_kwargs={'time_zone': zone})))
    reference = json.loads(json.dumps(catalog))
    catalog_path = select(catalog, tmp_path, stream='items', replication_method='LOG_BASED')
    first = log_sync(config, catalog_path, None, tmp_path)
    with my.cursor() as cursor:
        cursor.execute("INSERT INTO items VALUES (2, '2026-07-08 09:10:11', "
                       "'2026-07-08 09:10:11')")
    if zone != '+02:00':
        # A named zone's offset changes through the year: the log's UTC times are refused.
        with pytest.raises(AssertionError, match='time_zone of UTC or an offset'):
            log_sync(config, catalog_path, states(first)[-1], tmp_path)
        return
    changes = records(log_sync(config, catalog_path, states(first)[-1], tmp_path))
    table = full_read(config, reference, tmp_path)
    assert len(changes) == 1
    change = changes[0]
    change.pop('_mage_deleted_at')
    change.pop('lsn')
    assert change == table[2]


def test_the_tutorial_pipeline_copies_the_table_then_its_changes(
        mage_project, mysql_settings, my, mysql_database, tmp_path, monkeypatch):
    """docs/guides/mysql-log-based.mdx, run by Mage as its scheduler runs it: the first run
    copies the table, the next copies the changes read from the binary log, a deleted row
    kept with its _mage_deleted_at."""
    import textwrap

    from integration_tests.mage_runner import run_integration_pipeline
    from integration_tests.mysql.test_integrations import (
        connection_config,
        singer_binary,
    )
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    target = f'{mysql_database}_copy'
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(40), '
                       'amount DECIMAL(10, 2))')
        cursor.execute('INSERT INTO orders WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL '
                       'SELECT i + 1 FROM n WHERE i < 50) '
                       "SELECT i, CONCAT('order ', i), i * 1.25 FROM n")
        cursor.execute(f'CREATE DATABASE `{target}`')
    try:
        monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
        _, catalog = discover(mysql_settings, mysql_database, tmp_path)
        catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'orders']
        for stream in catalog['streams']:
            stream['replication_method'] = 'LOG_BASED'
            for metadata in stream['metadata']:
                metadata['metadata']['selected'] = True
        name = f'log_based_{uuid.uuid4().hex[:8]}'
        pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                                   repo_path=mage_project)
        with open(pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=catalog), file)

        def block(kind, settings):
            created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                                   else 'data_exporter', mage_project, language='yaml')
            with open(created.file_path, 'w') as file:
                file.write(f'{kind}: mysql\nconfig:\n' + textwrap.indent(
                    '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()),
                    '  ') + '\n')
            return created

        source = block('source', connection_config(mysql_settings, mysql_database))
        destination = block('destination', connection_config(mysql_settings, target,
                                                              table='orders'))
        pipeline.add_block(source)
        pipeline.add_block(destination, upstream_block_uuids=[source.uuid])

        def copied():
            with my.cursor() as cursor:
                cursor.execute(f'SELECT id, note, amount, _mage_deleted_at IS NOT NULL '
                               f'FROM `{target}`.orders ORDER BY id')
                return {row[0]: (row[1], float(row[2]), bool(row[3]))
                        for row in cursor.fetchall()}

        run_integration_pipeline(pipeline.uuid)
        assert copied() == {n: (f'order {n}', n * 1.25, False) for n in range(1, 51)}

        with my.cursor() as cursor:
            cursor.execute("UPDATE orders SET note = 'changed' WHERE id = 1")
            cursor.execute('DELETE FROM orders WHERE id = 2')
            cursor.execute("INSERT INTO orders VALUES (51, 'new', 9.99)")
        run = run_integration_pipeline(pipeline.uuid)
        logs = '\n'.join(str(block_run.logs) for block_run in run.block_runs
                         if '_source' in block_run.block_uuid)
        assert 'Reading the binary log of orders from binlog.' in logs
        rows = copied()
        assert rows[1] == ('changed', 1.25, False)
        assert rows[2] == ('order 2', 2.5, True)
        assert rows[51] == ('new', 9.99, False)
        assert len(rows) == 51
    finally:
        with my.cursor() as cursor:
            cursor.execute(f'DROP DATABASE IF EXISTS `{target}`')


@pytest.mark.timeout(3600)
def test_an_exported_service_reads_the_binary_log_between_its_runs(
        mage_project, mysql_settings, my, mysql_database, tmp_path):
    """A LOG_BASED stream in an exported service: the first run reads the table, the
    service keeps the destination's state (the log position) in its data folder, and the
    next runs read only the changes after it."""
    import textwrap
    import time

    from integration_tests.exported_services import RunningService
    from integration_tests.mysql.test_integrations import singer_binary
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.pipeline_services import export

    target = f'{mysql_database}_copy'
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(40))')
        cursor.execute("INSERT INTO orders VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        cursor.execute(f'CREATE DATABASE `{target}`')
    service = None
    try:
        _, catalog = discover(mysql_settings, mysql_database, tmp_path)
        catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'orders']
        for stream in catalog['streams']:
            stream['replication_method'] = 'LOG_BASED'
            for metadata in stream['metadata']:
                metadata['metadata']['selected'] = True
        name = f'binlog_{uuid.uuid4().hex[:8]}'
        pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                                   repo_path=mage_project)
        with open(pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=catalog), file)

        def connection(database, extra=''):
            return textwrap.indent(textwrap.dedent(f'''\
                host: {mysql_settings['host']}
                port: {mysql_settings['port']}
                database: {database}
                username: {mysql_settings['user']}
                password: "{{{{ env_var('MYSQL_PASSWORD') }}}}"
            ''') + extra, '  ')

        source = Block.create(f'{name}_source', 'data_loader', mage_project, language='yaml')
        with open(source.file_path, 'w') as file:
            file.write(f'source: mysql\nconfig:\n{connection(mysql_database)}')
        destination = Block.create(f'{name}_destination', 'data_exporter', mage_project,
                                   language='yaml')
        with open(destination.file_path, 'w') as file:
            file.write(f'destination: mysql\nconfig:\n{connection(target, "table: orders")}\n')
        pipeline.add_block(source)
        pipeline.add_block(destination, upstream_block_uuids=[source.uuid])

        captured = export.capture(mage_project, [name], name='binlog')
        directory = export.write(captured, str(tmp_path / 'service'), force=True)
        service = RunningService(singer_binary(), directory, tmp_path / 'data',
                                 MYSQL_PASSWORD=mysql_settings['password'])
        service.start()

        def run():
            deadline = time.time() + 120
            while True:
                try:
                    result = service.post(f'/v1/pipelines/{name}/runs?wait=300', {},
                                          timeout=320)
                    assert result['status'] == 'completed', (
                        result, service.log.read_text()[-4000:])
                    return result
                except OSError:
                    if time.time() > deadline:
                        raise AssertionError(service.log.read_text()[-4000:])
                    time.sleep(0.5)

        def copied():
            with my.cursor() as cursor:
                cursor.execute(f'SELECT id, note, _mage_deleted_at IS NOT NULL '
                               f'FROM `{target}`.orders ORDER BY id')
                return {row[0]: (row[1], bool(row[2])) for row in cursor.fetchall()}

        run()
        assert copied() == {1: ('one', False), 2: ('two', False), 3: ('three', False)}
        state = next((tmp_path / 'data' / 'integration').rglob('destination_state.jsonl'))
        assert '"lsn"' in state.read_text()

        with my.cursor() as cursor:
            cursor.execute("UPDATE orders SET note = 'changed' WHERE id = 1")
            cursor.execute('DELETE FROM orders WHERE id = 2')
            cursor.execute("INSERT INTO orders VALUES (4, 'four')")
        run()
        assert copied() == {1: ('changed', False), 2: ('two', True), 3: ('three', False),
                            4: ('four', False)}
        assert 'Reading the binary log of orders from binlog.' in service.log.read_text()

        # Nothing changed: the third run reads nothing and keeps the table.
        run()
        assert copied()[4] == ('four', False)
    finally:
        if service is not None:
            service.stop()
        with my.cursor() as cursor:
            cursor.execute(f'DROP DATABASE IF EXISTS `{target}`')


def test_compressed_transactions_are_read_whole(mysql_settings, my, mysql_database,
                                                tmp_path):
    """binlog_transaction_compression: each transaction comes as one payload event, then
    its events, whose ends are not log positions. The read stopped at the payload that
    ended the log, before its changes, and lost them (I-850)."""
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE items (id INT PRIMARY KEY, v VARCHAR(20))')
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='items', replication_method='LOG_BASED')
    first = log_sync(config, catalog_path, None, tmp_path)
    with my.cursor() as cursor:
        cursor.execute('SET SESSION binlog_transaction_compression = ON')
        cursor.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b')")
        cursor.execute("UPDATE items SET v = 'c' WHERE id = 1")
        cursor.execute('DELETE FROM items WHERE id = 2')
    changes = log_sync(config, catalog_path, states(first)[-1], tmp_path)
    assert [(r['id'], r['v'], r['_mage_deleted_at'] is not None)
            for r in records(changes)] == [
        (1, 'a', False), (2, 'b', False), (1, 'c', False), (2, 'b', True)]
    # Positions of transactions, in order, and the bookmark past the last one.
    positions = [r['lsn'] for r in records(changes)]
    assert positions[0] < positions[2] < positions[3]
    after = states(changes)[-1]['bookmarks']['items']['lsn']
    assert after > positions[3]
    assert records(log_sync(config, catalog_path, states(changes)[-1], tmp_path)) == []


def test_a_read_goes_on_into_the_next_log_file(mysql_settings, my, mysql_database, tmp_path):
    """Changes on both sides of a new binary log file (FLUSH BINARY LOGS) are read in one
    sync, in order, and the bookmark is in the new file."""
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE items (id INT PRIMARY KEY, v VARCHAR(20))')
    config, catalog = discover(mysql_settings, mysql_database, tmp_path)
    catalog_path = select(catalog, tmp_path, stream='items', replication_method='LOG_BASED')
    first = log_sync(config, catalog_path, None, tmp_path)
    before = states(first)[-1]['bookmarks']['items']['lsn']
    with my.cursor() as cursor:
        cursor.execute("INSERT INTO items VALUES (1, 'old file')")
        cursor.execute('FLUSH BINARY LOGS')
        cursor.execute("INSERT INTO items VALUES (2, 'new file')")
    changes = log_sync(config, catalog_path, states(first)[-1], tmp_path)
    assert [r['v'] for r in records(changes)] == ['old file', 'new file']
    after = states(changes)[-1]['bookmarks']['items']['lsn']
    # The file's number is the bookmark's high part.
    assert after >> 32 == (before >> 32) + 1
