"""
A sink slower than the consumer group's max.poll.interval.ms keeps its partitions: the poll
thread goes on polling (partitions paused) while the stream waits for the sink, so the
consumer does not leave the group, nothing is revoked and nothing is read again
(FAILURE_MODES "a stream slower than max.poll.interval"). Here the interval is 6 s and each
batch takes the sink 15 s.
"""
import collections
import time
import uuid

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_exported_stream import produce
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    Receiver,
    make_pipeline,
    topics,
    wait_for,
)

TOTAL = 600


def test_a_sink_slower_than_the_poll_interval_keeps_the_partitions(
    mage_project, kafka_bootstrap, topics, tmp_path,  # noqa: F811
):
    receiver = Receiver(delay=15)
    group = f'g_{uuid.uuid4().hex[:8]}'
    pipeline = make_pipeline(mage_project, topics, group, receiver.url, batch_size=200,
                             librdkafka={'max.poll.interval.ms': 6000,
                                         'session.timeout.ms': 6000})
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        produce(kafka_bootstrap, topics[0], range(TOTAL))
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        assert wait_for(lambda: len(set(receiver.ids())) >= TOTAL, timeout=240), (
            len(set(receiver.ids())), service.log.read_text()[-3000:])
        time.sleep(5)
        log = service.log.read_text()
        counts = collections.Counter(receiver.ids())
        again = {i: n for i, n in counts.items() if n > 1}
        assert 'max.poll.interval' not in log.lower() and 'maxpoll' not in log.lower(), \
            log[-3000:]
        assert not again, f'{len(again)} messages delivered again'
    finally:
        if service:
            service.stop()
        receiver.close()
        pipeline.delete()
