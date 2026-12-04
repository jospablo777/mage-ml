"""
An exported stream that writes to MySQL with MageML's MySQL sink settings (an io_config.yaml
profile and config.table_name): the engine's table has the columns and values MageML's
Python sink (mage_ai.io.mysql's export) makes of the same messages; integers past 64 bits
keep every digit; a new field adds a column; unique_conflict_method UPDATE upserts.
"""
import json
import textwrap
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    TOKEN,
    RunningService,
    export_service,
    stream_service_binary,
)

TRANSFORM = '''
from typing import Dict, List


@transformer
def passthrough(messages: List[Dict], *args, **kwargs):
    return messages
'''
MESSAGES = [
    {'Event ID': 1, 'price': 0.1, 'city': 'Zürich 🚀', 'quote': "it's \\ fine",
     'attrs': {'n': 1, 'tags': ['a']}, 'ok': True, 'count': 7},
    {'Event ID': 2, 'price': 2.5, 'city': None, 'quote': '', 'attrs': None, 'ok': False,
     'count': None},
]


def make_pipeline(project, sink):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'my_sink_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, language, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language=language,
                             pipeline=pipeline)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', 'connector_type: webhook\nanswer_within_seconds: 20\n',
                 'yaml')
    step = add('pass', 'transformer', TRANSFORM, 'python', [source])
    add('sink', 'data_exporter', sink, 'yaml', [step])
    return pipeline


def post(service, pipeline, messages):
    request = urllib.request.Request(
        f'http://127.0.0.1:{service.port}/v1/streams/{pipeline}/messages',
        data=json.dumps(messages).encode(), method='POST',
        headers={'Authorization': f'Bearer {TOKEN}', 'Content-Type': 'application/json'},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def run_engine(mage_project, tmp_path, sink, batches, env):
    pipeline = make_pipeline(mage_project, sink)
    statuses = []
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            for batch in batches:
                statuses.append(post(service, pipeline.uuid, batch))
        finally:
            service.stop()
    finally:
        pipeline.delete()
    return statuses


def columns(my, table):
    with my.cursor() as cursor:
        cursor.execute(
            'SELECT column_name, column_type FROM information_schema.columns '
            'WHERE table_schema = DATABASE() AND table_name = %s ORDER BY column_name',
            (table,),
        )
        return dict(cursor.fetchall())


def rows(my, table, order='event_id'):
    with my.cursor() as cursor:
        cursor.execute(f'SELECT * FROM `{table}` ORDER BY `{order}`')
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def environment(mysql_settings, mysql_database):
    return dict(
        MAGE_TEST_MYSQL_HOST=mysql_settings['host'],
        MAGE_TEST_MYSQL_PORT=str(mysql_settings['port']),
        MAGE_TEST_MYSQL_USER=mysql_settings['user'],
        MAGE_TEST_MYSQL_PASSWORD=mysql_settings['password'],
        MAGE_TEST_MYSQL_DATABASE=mysql_database,
    )


def test_the_engine_writes_the_table_python_writes(
    mage_project, tmp_path, my, mysql_settings, mysql_database, monkeypatch,
):
    env = environment(mysql_settings, mysql_database)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    sink = 'connector_type: mysql\nprofile: mysql\nconfig:\n  table_name: events_engine\n'
    assert run_engine(mage_project, tmp_path, sink, [MESSAGES], env) == [200]

    from mage_ai.streaming.sinks.generic_io import GenericIOSink

    python = GenericIOSink(dict(connector_type='mysql', profile='mysql',
                                config=dict(table_name='events_python')))
    python.batch_write([dict(m) for m in MESSAGES])
    python.destroy()
    my.commit()

    assert columns(my, 'events_engine') == columns(my, 'events_python')
    engine_rows, python_rows = rows(my, 'events_engine'), rows(my, 'events_python')
    for row in engine_rows + python_rows:
        if row['attrs'] is not None:
            row['attrs'] = json.loads(row['attrs'])
    assert engine_rows == python_rows
    # Reserved words (quote, count, name) get a leading _, as Python names them.
    assert engine_rows[0]['city'] == 'Zürich 🚀' and engine_rows[0]['_quote'] == "it's \\ fine"


def test_upserts_new_columns_and_wide_integers(
    mage_project, tmp_path, my, mysql_settings, mysql_database,
):
    env = environment(mysql_settings, mysql_database)
    sink = textwrap.dedent('''\
        connector_type: mysql
        profile: mysql
        config:
          table_name: upserted
          unique_constraints: [Event ID]
          unique_conflict_method: UPDATE
    ''')
    statuses = run_engine(mage_project, tmp_path, sink, [
        [{'Event ID': 1, 'name': 'first', 'big': 2**70 + 1},
         {'Event ID': 2, 'name': 'second', 'big': None}],
        [{'Event ID': 1, 'name': 'updated', 'big': 5, 'note': 'a new column'},
         {'Event ID': 3, 'name': 'third', 'big': 2**70 + 1}],
    ], env)
    assert statuses == [200, 200]
    types = columns(my, 'upserted')
    assert types['event_id'] == 'bigint' and types['big'] == 'decimal(65,0)'
    assert types['_name'] == 'longtext' and types['note'] == 'longtext'
    found = rows(my, 'upserted')
    assert [(r['event_id'], r['_name'], r['note']) for r in found] == [
        (1, 'updated', 'a new column'), (2, 'second', None), (3, 'third', None),
    ]
    assert int(found[0]['big']) == 5 and int(found[2]['big']) == 2**70 + 1
    with my.cursor() as cursor:
        cursor.execute("SHOW INDEX FROM upserted WHERE Non_unique = 0")
        assert [row[4] for row in cursor.fetchall()] == ['event_id']


def test_a_sink_whose_connections_are_killed_writes_every_batch(
    mage_project, tmp_path, my, mysql_settings, mysql_database, monkeypatch,
):
    """
    MySQL ends the sink's connection between batches (KILL, as a failover or wait_timeout
    would): each batch is still written and answered, and nothing is lost.
    """
    env = environment(mysql_settings, mysql_database)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    sink = 'connector_type: mysql\nprofile: mysql\nconfig:\n  table_name: killed\n'
    pipeline = make_pipeline(mage_project, sink)
    statuses, killed = [], 0
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            for batch in range(12):
                statuses.append(post(service, pipeline.uuid, [
                    {'event_id': batch * 10 + i, 'n': i} for i in range(10)]))
                with my.cursor() as cursor:
                    cursor.execute(
                        'SELECT id FROM information_schema.processlist '
                        'WHERE db = %s AND id <> CONNECTION_ID()', (mysql_database,))
                    for (connection_id,) in cursor.fetchall():
                        try:
                            cursor.execute(f'KILL {int(connection_id)}')
                            killed += 1
                        except Exception:  # noqa: BLE001 - it may have ended on its own
                            pass
        finally:
            service.stop()
    finally:
        pipeline.delete()
    assert statuses == [200] * 12, (statuses, service.log.read_text()[-3000:])
    assert killed >= 5, killed
    my.commit()
    assert [r['event_id'] for r in rows(my, 'killed')] == list(range(120))
