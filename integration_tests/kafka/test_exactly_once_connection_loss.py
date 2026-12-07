"""
Kafka to PostgreSQL exactly once, with the database ending the stream's connections every
second while messages arrive (a failover, an administrator's pg_terminate_backend): each
time a transaction is lost, the stream starts again by itself from its last commit (I-946),
and the table, without a unique constraint, ends with each message's row once. No
orchestrator restarts the engine here, as under `mage start` or a dev run. A connection
ended between transactions is opened again without a restart.
"""
import threading
import time
import uuid

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_exactly_once_postgres import kept, make_pipeline
from integration_tests.kafka.test_exported_stream import produce
from integration_tests.kafka.test_sink_connection_loss import (
    end_engine_connections,
    engine_name,
)
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    topics,
    wait_for,
)

WAVES = 10
WAVE = 2000
TOTAL = WAVES * WAVE


def test_a_lost_transaction_starts_the_stream_again_from_its_last_commit(
    mage_project, kafka_bootstrap, topics, pg, schema, tmp_path,  # noqa: F811
):
    pipeline = make_pipeline(mage_project, topics[0], f'g_{uuid.uuid4().hex[:8]}', schema)
    name = engine_name()
    stop = threading.Event()
    ended = []
    service = None

    def end_connections():
        while not stop.is_set():
            time.sleep(1.0)
            try:
                ended.append(end_engine_connections(pg, name))
            except Exception:  # noqa: BLE001 - the test's own connection is not ended
                pg.rollback()

    def stream():
        return service.streams()[0]

    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap, PGAPPNAME=name)
        service.start()
        service.wait_running()
        cutter = threading.Thread(target=end_connections, daemon=True)
        cutter.start()
        for wave in range(WAVES):
            produce(kafka_bootstrap, topics[0], range(wave * WAVE, (wave + 1) * WAVE))
            time.sleep(1.0)
        assert wait_for(lambda: stream()['restarts'] >= 1, timeout=60), stream()
        stop.set()
        cutter.join()

        assert wait_for(lambda: kept(pg, schema, pipeline.uuid) == TOTAL, timeout=300), (
            stream(), service.log.read_text()[-4000:])
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT count(*), count(DISTINCT id), min(id), max(id) '
                           f'FROM {schema}.events')
            rows, distinct, low, high = cursor.fetchone()
        pg.rollback()

        assert (distinct, low, high) == (TOTAL, 0, TOTAL - 1), 'a message was lost'
        assert rows == TOTAL, f'{rows - TOTAL} messages written twice'
        final = stream()
        print(f'{sum(ended)} connections ended, {final["restarts"]} restarts')
        assert final['state'] == 'running', final
        assert service.process.poll() is None, 'the engine stopped'
        assert 'starts again (restart' in service.log.read_text()
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        stop.set()
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()
