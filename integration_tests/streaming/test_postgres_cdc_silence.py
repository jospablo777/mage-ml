"""
A PostgreSQL change stream whose replication connection stops passing anything while it
stays open (a proxy that stopped forwarding): the source waited for it without end, and the
server kept the slot's log for it. Now it is taken as lost once the server, asked for a
keepalive, sends nothing back, and the stream reads on when the network heals (I-782).
Toxiproxy's timeout toxic with timeout 0 drops every byte and keeps the connection open.
"""
import json
import os
import time
import urllib.request
import uuid

import pytest

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.streaming.test_exported_postgres_cdc import (  # noqa: F401 (fixture)
    cdc,
    execute,
    query,
    wait_for,
)

PROXY_PORT = int(os.getenv('MAGE_TEST_TOXIPROXY_PROXY2_PORT', '18667'))


def toxiproxy(url, method, path, body=None):
    request = urllib.request.Request(
        f'{url}{path}', method=method, data=None if body is None else json.dumps(body).encode(),
        headers={'Content-Type': 'application/json'},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read()


@pytest.fixture
def proxy(toxiproxy_url):
    name = f'pg_{uuid.uuid4().hex[:8]}'
    toxiproxy(toxiproxy_url, 'POST', '/proxies', dict(
        name=name, listen='0.0.0.0:8667', upstream='postgres:5432', enabled=True,
    ))
    yield name
    toxiproxy(toxiproxy_url, 'DELETE', f'/proxies/{name}')


def make_pipeline(project, postgres_settings, schema, names):
    from pathlib import Path

    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'pg_silent_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, settings, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language='yaml',
                             pipeline=pipeline)
        Path(block.file_path).write_text('\n'.join(
            f'{k}: {json.dumps(v)}' for k, v in settings.items()))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    common = dict(database=postgres_settings['dbname'],
                  password="{{ env_var('PG_PASSWORD') }}", sslmode='disable')
    source = add('source', 'data_loader', dict(
        connector_type='postgres', user=postgres_settings['user'],
        # Through the proxy, which the test can stop.
        host='127.0.0.1', port=PROXY_PORT,
        replication_slot=names['slot'], publication_name=names['publication'],
        tables=[f'{schema}.events'], batch_size=100, batch_timeout=0.2, **common,
    ))
    add('sink', 'data_exporter', dict(
        connector_type='postgres', username=postgres_settings['user'],
        host=postgres_settings['host'], port=int(postgres_settings['port']),
        schema=schema, table='changes', allow_reserved_words=True, **common,
    ), [source])
    return pipeline


def test_a_silent_replication_connection_is_taken_as_lost_and_reading_resumes(
    mage_project, postgres_settings, pg, schema, cdc, proxy, toxiproxy_url,  # noqa: F811
    tmp_path,
):
    pipeline = make_pipeline(mage_project, postgres_settings, schema, cdc)
    count = f'SELECT count(*) FROM {schema}.changes'
    slot = f"SELECT 1 FROM pg_replication_slots WHERE slot_name = '{cdc['slot']}'"
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(
            stream_service_binary(), directory, tmp_path / 'data',
            PG_PASSWORD=postgres_settings['password'],
            MAGE_PG_REPLICATION_SILENCE_SECONDS='6',
        )
        service.start()
        try:
            service.wait_running()
            assert wait_for(lambda: query(pg, slot)), 'the replication slot'
            execute(pg, f"INSERT INTO {schema}.events (id, name) VALUES (1, 'before')")
            assert wait_for(lambda: query(pg, count)[0][0] == 1), service.log.read_text()
            # Nothing passes from now on, and the connection stays open.
            for stream in ('downstream', 'upstream'):
                toxiproxy(toxiproxy_url, 'POST', f'/proxies/{proxy}/toxics', dict(
                    name=f'silence_{stream}', type='timeout', stream=stream,
                    attributes=dict(timeout=0)))
            execute(pg, f"INSERT INTO {schema}.events (id, name) VALUES (2, 'during')")
            taken = wait_for(lambda: 'the server sent nothing for' in service.log.read_text(),
                             timeout=60)
            assert taken, service.log.read_text()[-4000:]
            for stream in ('downstream', 'upstream'):
                toxiproxy(toxiproxy_url, 'DELETE', f'/proxies/{proxy}/toxics/silence_{stream}')
            resumed = wait_for(lambda: query(pg, count)[0][0] >= 2, timeout=90)
            assert resumed, service.log.read_text()[-4000:]
            time.sleep(1)
        finally:
            service.stop()
    finally:
        pipeline.delete()
    names = query(pg, f'SELECT DISTINCT name FROM {schema}.changes ORDER BY name')
    assert names == [('before',), ('during',)]
