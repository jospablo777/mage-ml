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
# Waves go on, up to this many, until the stream has restarted.
MAX_WAVES = 60
WAVE = 2000


def test_a_lost_transaction_starts_the_stream_again_from_its_last_commit(
    mage_project, kafka_bootstrap, topics, pg, schema, tmp_path,  # noqa: F811
):
    pipeline = make_pipeline(mage_project, topics[0], f'g_{uuid.uuid4().hex[:8]}', schema)
    name = engine_name()
    stop = threading.Event()
    ended = []
    service = None
    cutter = None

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
        # Messages go on until a cut lands inside a transaction: a cut between batches ends
        # an idle connection, which the engine replaces without a restart. With the waves
        # sent up front, a fast engine finished them between cuts and the test waited for a
        # restart that nothing could cause (I-1113).
        waves = 0
        while waves < WAVES or (stream()['restarts'] < 1 and waves < MAX_WAVES):
            produce(kafka_bootstrap, topics[0], range(waves * WAVE, (waves + 1) * WAVE))
            waves += 1
            time.sleep(1.0)
        total = waves * WAVE
        try:
            wait_for(lambda: stream()['restarts'] >= 1, timeout=60)
        except AssertionError:
            raise AssertionError(
                f'no restart after {waves} waves: {sum(ended)} connections ended in '
                f'{len(ended)} cuts; stream {stream()}') from None
        stop.set()
        cutter.join()

        assert wait_for(lambda: kept(pg, schema, pipeline.uuid) == total, timeout=300), (
            stream(), service.log.read_text()[-4000:])
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT count(*), count(DISTINCT id), min(id), max(id) '
                           f'FROM {schema}.events')
            rows, distinct, low, high = cursor.fetchone()
        pg.rollback()

        assert (distinct, low, high) == (total, 0, total - 1), 'a message was lost'
        assert rows == total, f'{rows - total} messages written twice'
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
        if cutter is not None:
            # Before the fixtures close the connection the cutter uses.
            cutter.join(10)
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()
