"""
An exported stream service under steady load for an hour (make test-stream-soak): a Kafka
source at 300 messages a second over 20,000 keys with keyed state, two partitions, a Kafka
sink. Each minute it records the service's memory, file descriptors, threads, processes,
state files and lag (one JSON line each in MAGE_TEST_STREAM_SOAK_OUT); at the end every
message produced is in the output topic, and memory, file descriptors and state files did
not grow without bound.

Measured 2026-12-06 (macOS, debug engine build): 1,081,200 in and out, memory 93 MB at
start, 118 MB peak, 84 MB at the end, 36 to 39 file descriptors, 32 threads, at most 502
state files (AUDIT_2026-12 in the plan).
"""
import json
import os
import threading
import time
import uuid
from pathlib import Path

import psutil
import pytest
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_savepoints import make_pipeline

MINUTES = int(os.getenv('MAGE_TEST_STREAM_SOAK_MINUTES', '60'))
RATE = int(os.getenv('MAGE_TEST_STREAM_SOAK_RATE', '300'))
KEYS = 20_000
OUT = Path(os.getenv('MAGE_TEST_STREAM_SOAK_OUT') or 'stream-soak.jsonl')
# Past the first minutes (start, first state files), memory and file descriptors stay
# within these of their value at minute 5; state files stay under the change log's fold.
MEMORY_GROWTH = 2.0
FDS_GROWTH = 20
MAX_STATE_FILES = 1_000

# An hour with the stream engine built: when asked (make test-stream-soak), not on each push.
pytestmark = pytest.mark.skipif(
    os.getenv('MAGE_TEST_STREAM_SOAK') != '1',
    reason='set MAGE_TEST_STREAM_SOAK=1 (make test-stream-soak)',
)


def end_offsets(bootstrap, topic):
    consumer = KafkaConsumer(bootstrap_servers=bootstrap)
    parts = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or []]
    total = sum(consumer.end_offsets(parts).values()) if parts else 0
    consumer.close()
    return total


def test_a_stream_service_holds_steady_for_an_hour(kafka_bootstrap, mage_project, tmp_path):
    topics = [f'soak_in_{uuid.uuid4().hex[:8]}', f'soak_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=2, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}', bounded=False)
    directory = export_service(mage_project, pipeline.uuid, tmp_path)
    service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                             KAFKA_BOOTSTRAP=kafka_bootstrap)
    service.start()
    service.wait_running()
    produced = [0]
    stop = threading.Event()

    def produce():
        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 key_serializer=lambda k: k.encode(),
                                 value_serializer=lambda v: json.dumps(v).encode(),
                                 linger_ms=20)
        i = 0
        while not stop.is_set():
            started = time.time()
            for _ in range(RATE):
                key = f'k{i % KEYS}'
                producer.send(topics[0], key=key, value=dict(id=i, key=key, pad='x' * 200))
                i += 1
            producer.flush()
            produced[0] = i
            time.sleep(max(0.0, 1.0 - (time.time() - started)))
        producer.close()

    thread = threading.Thread(target=produce, daemon=True)
    thread.start()
    process = psutil.Process(service.process.pid)
    rows = []
    try:
        for minute in range(MINUTES + 1):
            procs = [process] + process.children(recursive=True)
            rss = sum(p.memory_info().rss for p in procs) / 1e6
            fds = sum(p.num_fds() for p in procs)
            threads = sum(p.num_threads() for p in procs)
            out = end_offsets(kafka_bootstrap, topics[1])
            files = sum(1 for _ in (tmp_path / 'data').rglob('*') if _.is_file())
            row = dict(minute=minute, produced=produced[0], out=out,
                       lag=produced[0] - out, rss_mb=round(rss, 1),
                       service_rss_mb=round(process.memory_info().rss / 1e6, 1),
                       fds=fds, threads=threads, processes=len(procs), data_files=files)
            rows.append(row)
            with OUT.open('a') as f:
                f.write(json.dumps(row) + '\n')
            assert service.process.poll() is None, service.log.read_text()[-4000:]
            if minute < MINUTES:
                time.sleep(60)
        stop.set()
        thread.join()
        deadline = time.time() + 600
        while end_offsets(kafka_bootstrap, topics[1]) < produced[0] and time.time() < deadline:
            time.sleep(5)
        final = end_offsets(kafka_bootstrap, topics[1])
        with OUT.open('a') as f:
            f.write(json.dumps(dict(final_out=final, produced=produced[0])) + '\n')
        assert final == produced[0], (final, produced[0])
        settled = rows[min(5, len(rows) - 1)]
        peak = max(rows, key=lambda r: r['rss_mb'])
        assert peak['rss_mb'] <= settled['rss_mb'] * MEMORY_GROWTH, (settled, peak)
        assert max(r['fds'] for r in rows) <= settled['fds'] + FDS_GROWTH, rows
        assert max(r['data_files'] for r in rows) <= MAX_STATE_FILES, rows
        service.stop()
    finally:
        stop.set()
        if service.process.poll() is None:
            service.stop()
        with OUT.open('a') as f:
            f.write(json.dumps(dict(log_tail=service.log.read_text()[-3000:])) + '\n')
        pipeline.delete()
