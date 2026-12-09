"""
The Kafka sink on the engine takes messages apart as MageML's does: from `{"data": ...,
"metadata": {"dest_topic", "key", "time"}}` it writes `data`, to `dest_topic` when the
message names one, with its key and timestamp. A stream that reads with include_metadata
and writes to Kafka keeps each message's key and time, and a transformer routes messages by
setting dest_topic.
"""
import json
import os
import shutil
import subprocess
import sys
import textwrap
import time
import uuid
from pathlib import Path

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    topics,
    wait_for,
)
from integration_tests.kafka.test_trigger_run import RUN


def read_all(bootstrap, topic, count, timeout=180):
    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap, auto_offset_reset='earliest',
                             enable_auto_commit=False, group_id=None)
    found = []
    try:
        wait_for(lambda: found.extend(
            r for records in consumer.poll(timeout_ms=500).values() for r in records
        ) or len(found) >= count, timeout=timeout)
    finally:
        consumer.close()
    return found


# Message times near now: Kafka deletes records older than its retention (7 days) by their
# own timestamps, every few minutes, so messages stamped 2025-11-24 vanished between their
# send and the stream's read whenever a check fell in between (K1, I-1048).
BASE_MS = int(time.time() * 1000) - 60_000


def engine_counters(log_text: str) -> str:
    """The running engine's /metrics lines with a value other than 0, read from the address
    its log names; or why they could not be read."""
    import re
    import urllib.request

    found = re.search(r'on (http://127\.0\.0\.1:\d+)', log_text)
    if not found:
        return 'The engine log names no address, so no counters.'
    try:
        with urllib.request.urlopen(f'{found.group(1)}/metrics', timeout=5) as response:
            text = response.read().decode()
    except OSError as error:
        return f'The engine counters could not be read: {error}'
    lines = [line for line in text.splitlines()
             if line and not line.startswith('#') and not line.endswith(' 0')]
    try:
        # Whether the source has partitions and how far each is (K1: no batch at all).
        with urllib.request.urlopen(f'{found.group(1)}/v1/streams', timeout=5) as response:
            streams = response.read().decode()[:3000]
    except OSError as error:
        streams = f'unread: {error}'
    return 'Engine counters:\n' + '\n'.join(lines[:120]) + f'\nStreams: {streams}'


# The hunt (.github/workflows/stream_hunt.yml) sets these: librdkafka's consumer group and
# fetch log in the stream's log, and a folder that keeps a failed run's whole log.
KAFKA_DEBUG = os.getenv('MAGE_TEST_KAFKA_DEBUG', '')
KEEP_LOGS = os.getenv('MAGE_TEST_KEEP_LOGS', '')


def librdkafka_debug() -> str:
    if not KAFKA_DEBUG:
        return ''
    return f'\n        librdkafka:\n          debug: {KAFKA_DEBUG}'


def keep_log(log_path: Path) -> None:
    if KEEP_LOGS and log_path.is_file():
        folder = Path(KEEP_LOGS)
        folder.mkdir(parents=True, exist_ok=True)
        shutil.copy(log_path, folder / f'{log_path.parent.name}-{uuid.uuid4().hex[:6]}.log')


def test_metadata_routes_messages_with_their_keys_and_times(
    mage_project, kafka_bootstrap, topics, tmp_path,  # noqa: F811
):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    odd_topic = f'it_odd_{uuid.uuid4().hex[:10]}'
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(odd_topic, num_partitions=1, replication_factor=1)])
    suffix = uuid.uuid4().hex[:8]
    pipeline = Pipeline.create(f'route_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)

    def add(name, kind, code, upstream=(), language='yaml'):
        block = Block.create(f'route_{suffix}_{name}', kind, mage_project, language=language)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        include_metadata: true
        batch_size: 100
        timeout_ms: 200{librdkafka_debug()}
    ''')
    route = add('route', 'transformer', f'''
        @transformer
        def route(messages, *args, **kwargs):
            for message in messages:
                if message['data']['id'] % 2:
                    message['metadata']['dest_topic'] = '{odd_topic}'
            return messages
    ''', [source], language='python')
    add('sink', 'data_exporter', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[1]}
    ''', [route])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
        for i in range(40):
            producer.send(topics[0], key=f'k-{i}'.encode(),
                          value=json.dumps(dict(id=i)).encode(),
                          timestamp_ms=BASE_MS + i)
        producer.flush()
        producer.close()
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )
        try:
            even = read_all(kafka_bootstrap, topics[1], 20)
            odd = read_all(kafka_bootstrap, odd_topic, 20)
        except AssertionError as error:
            # A timeout said only "timed out" (CI, 2026-12-08): the stream's own log says why.
            # Its log has no line per batch (CI, 2026-12-08, twice: "starts" and nothing
            # more): the engine's counters say which stage stopped.
            state = 'is running' if run.poll() is None else 'ended'
            log_text = log_path.read_text()
            counters = engine_counters(log_text)
            keep_log(log_path)
            raise AssertionError(f'{error}; the stream {state}:\n{log_text[-4000:]}\n'
                                 f'{counters}') from error
        log_text = log_path.read_text()
        assert 'runs on the engine' in log_text, log_text[-3000:]
        for records, parity in ((even, 0), (odd, 1)):
            assert len(records) == 20, log_text[-3000:]
            for record in records:
                # data alone, with the source message's key and time.
                value = json.loads(record.value)
                assert value == dict(id=value['id']), record.value
                assert value['id'] % 2 == parity
                assert record.key == f'k-{value["id"]}'.encode()
                assert record.timestamp == BASE_MS + value['id']
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()
        admin.delete_topics([odd_topic])
        admin.close()


def test_a_table_sink_writes_data_columns_and_a_metadata_column(
    mage_project, kafka_bootstrap, topics, postgres_settings, pg, tmp_path,  # noqa: F811
):
    """MageML's table sinks: a {"data", "metadata"} message is a row of data's columns, with
    the metadata in a metadata column."""
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    suffix = uuid.uuid4().hex[:8]
    table = f'meta_{suffix}'
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE public.{table} (id integer, label text, metadata jsonb)')
    pg.commit()
    pipeline = Pipeline.create(f'meta_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)

    def add(name, kind, code, upstream=()):
        block = Block.create(f'meta_{suffix}_{name}', kind, mage_project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        include_metadata: true
        batch_size: 100
        timeout_ms: 200
    ''')
    add('sink', 'data_exporter', f'''
        connector_type: postgres
        host: {postgres_settings['host']}
        port: {postgres_settings['port']}
        database: {postgres_settings['dbname']}
        username: {postgres_settings['user']}
        password: "{{{{ env_var('PG_PASSWORD') }}}}"
        schema: public
        table: {table}
    ''', [source])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
        for i in range(30):
            producer.send(topics[0], key=f'k-{i}'.encode(),
                          value=json.dumps(dict(id=i, label=f'n{i}')).encode(),
                          timestamp_ms=BASE_MS + i)
        producer.flush()
        producer.close()
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         PG_PASSWORD=postgres_settings['password'],
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )

        def rows():
            with pg.cursor() as cursor:
                cursor.execute(f'SELECT id, label, metadata FROM public.{table} ORDER BY id')
                found = cursor.fetchall()
            pg.commit()
            return found

        wait_for(lambda: len(rows()) == 30, timeout=180)
        assert 'runs on the engine' in log_path.read_text()
        for i, (id_, label, metadata) in enumerate(rows()):
            assert (id_, label) == (i, f'n{i}')
            assert metadata['key'] == f'k-{i}'
            assert metadata['time'] == BASE_MS + i
            assert metadata['topic'] == topics[0]
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()
        with pg.cursor() as cursor:
            cursor.execute(f'DROP TABLE IF EXISTS public.{table}')
        pg.commit()
