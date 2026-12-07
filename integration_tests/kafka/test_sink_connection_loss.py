"""
A PostgreSQL sink whose connections the database ends while a stream writes (a failover, an
administrator's pg_terminate_backend, an idle timeout in a pooler): the sink connects again,
the batch is written again, and every message reaches the table; the stream never stops.
"""
import os
import textwrap
import threading
import time
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_exported_stream import produce
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    topics,
    wait_for,
)

TOTAL = 3000


def make_pipeline(project, topic, group, schema):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'cut_pg_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topic}
        consumer_group: {group}
        auto_offset_reset: earliest
        batch_size: 50
        timeout_ms: 100
    ''')
    add('rows', 'data_exporter', f'''
        connector_type: postgres
        database: "{{{{ env_var('MAGE_TEST_POSTGRES_DBNAME') }}}}"
        host: "{{{{ env_var('MAGE_TEST_POSTGRES_HOST') }}}}"
        password: "{{{{ env_var('MAGE_TEST_POSTGRES_PASSWORD') }}}}"
        port: "{{{{ env_var('MAGE_TEST_POSTGRES_PORT') }}}}"
        username: "{{{{ env_var('MAGE_TEST_POSTGRES_USER') }}}}"
        schema: {schema}
        table: events
        unique_constraints: [id]
    ''', [source])
    return pipeline


def test_a_sink_whose_connections_are_ended_writes_every_message(
    mage_project, kafka_bootstrap, topics, pg, schema, tmp_path,  # noqa: F811
):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.events (id integer PRIMARY KEY, amount integer)')
    pg.commit()
    pipeline = make_pipeline(mage_project, topics[0], f'g_{uuid.uuid4().hex[:8]}', schema)
    stop = threading.Event()
    ended = []

    def engine_ports():
        # The local ports of this test's engine's connections. Every engine names its
        # connections mage-stream, and tests run in parallel: ending them all stopped another
        # test's exactly-once stream in CI (I-945).
        import psutil

        process = psutil.Process(service.process.pid)
        found = []
        for each in [process] + process.children(recursive=True):
            try:
                found += [c.laddr.port for c in each.net_connections(kind='tcp')
                          if c.raddr and c.raddr.port == int(pg.info.port)]
            except psutil.Error:
                continue
        return found

    def end_connections():
        while not stop.is_set():
            time.sleep(0.7)
            try:
                ports = engine_ports()
                if not ports:
                    continue
                with pg.cursor() as cursor:
                    cursor.execute(
                        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                        "WHERE application_name = 'mage-stream' AND pid <> pg_backend_pid() "
                        'AND client_port = ANY(%s)', (ports,))
                    ended.append(cursor.fetchone()[0])
                pg.commit()
            except Exception:  # noqa: BLE001 - the test's own connection is not ended
                pg.rollback()

    def count():
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT count(*) FROM {schema}.events')
            found = cursor.fetchone()[0]
        pg.rollback()
        return found

    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap,
                                 **{k: v for k, v in os.environ.items()
                                    if k.startswith('MAGE_TEST_POSTGRES_')})
        service.start()
        service.wait_running()
        cutter = threading.Thread(target=end_connections, daemon=True)
        cutter.start()
        for wave in range(6):
            produce(kafka_bootstrap, topics[0], range(wave * 500, (wave + 1) * 500))
            time.sleep(1.5)
        assert wait_for(lambda: count() == TOTAL, timeout=180), (
            count(), service.log.read_text()[-4000:])
        stop.set()
        cutter.join()
        stream = service.streams()[0]
        assert stream['state'] == 'running', stream
        assert sum(ended) >= 3, f'the test ended only {sum(ended)} connections'
    finally:
        stop.set()
        if service:
            service.stop()
        pipeline.delete()
