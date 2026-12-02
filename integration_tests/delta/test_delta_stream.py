"""
Streams into Delta Lake tables in MinIO: an exported service creates a table from its first
messages and appends every message, read back with deltalake; with exactly-once delivery the
engine is killed three times and the table ends with each message once and the source's
positions in its log (application transactions).
"""
import json
import textwrap
import threading
import time
import uuid
from pathlib import Path

import pytest
from kafka.admin import KafkaAdminClient, NewTopic

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_broker_restart import broker  # noqa: F401 (fixture)
from integration_tests.kafka.test_exported_stream import produce
from integration_tests.kafka.test_stream_conformance import wait_for

PARTITIONS = 2


@pytest.fixture
def delta_env(bucket, s3_settings):
    """What the service and deltalake reach MinIO with; the table goes in a new bucket."""
    return dict(
        DELTA_BUCKET=bucket,
        DELTA_ENDPOINT=s3_settings['endpoint_url'],
        DELTA_KEY=s3_settings['aws_access_key_id'],
        DELTA_SECRET=s3_settings['aws_secret_access_key'],
    )


def storage_options(env):
    return {
        'AWS_ENDPOINT_URL': env['DELTA_ENDPOINT'],
        'AWS_ACCESS_KEY_ID': env['DELTA_KEY'],
        'AWS_SECRET_ACCESS_KEY': env['DELTA_SECRET'],
        'AWS_REGION': 'us-east-1',
        'AWS_ALLOW_HTTP': 'true',
    }


def table_uri(env, table):
    return f's3://{env["DELTA_BUCKET"]}/lake/{table}'


def make_pipeline(project, topic, group, table, delivery='at_least_once'):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'delta_{uuid.uuid4().hex[:8]}'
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
        batch_size: 500
        timeout_ms: 200
        delivery: {delivery}
        # A killed engine leaves the group after 6 s (the broker's least), not 45: the next
        # one starts reading sooner.
        librdkafka:
          session.timeout.ms: "6000"
    ''')
    add('lake', 'data_exporter', f'''
        connector_type: delta
        table: "s3://{{{{ env_var('DELTA_BUCKET') }}}}/lake/{table}"
        storage_options:
          AWS_ENDPOINT_URL: "{{{{ env_var('DELTA_ENDPOINT') }}}}"
          AWS_ACCESS_KEY_ID: "{{{{ env_var('DELTA_KEY') }}}}"
          AWS_SECRET_ACCESS_KEY: "{{{{ env_var('DELTA_SECRET') }}}}"
          AWS_REGION: us-east-1
          AWS_ALLOW_HTTP: true
        create_table: true
        columns:
          amount: decimal(12, 2)
    ''', [source])
    return pipeline


def loaded(env, table):
    from deltalake import DeltaTable

    uri = table_uri(env, table)
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options(env)):
        return None
    return DeltaTable(uri, storage_options=storage_options(env))


def ids_in(env, table):
    delta = loaded(env, table)
    if delta is None:
        return []
    return delta.to_pyarrow_table(columns=['id'], engine='datafusion').column('id').to_pylist()


def new_topic(bootstrap):
    topic = f'it_delta_{uuid.uuid4().hex[:10]}'
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    admin.create_topics([NewTopic(topic, num_partitions=PARTITIONS, replication_factor=1)])
    admin.close()
    return topic


def topic_with_messages(bootstrap, total):
    topic = new_topic(bootstrap)
    produce(bootstrap, topic, range(total))
    return topic


def produced_over_time(bootstrap, topic, total, per_second=500):
    """Produces the messages at about per_second on a thread: a Delta commit is fast, and
    a stream with every message waiting keeps them all before a kill lands."""
    def run():
        chunk = per_second // 4
        for start in range(0, total, chunk):
            produce(bootstrap, topic, range(start, min(total, start + chunk)))
            time.sleep(0.25)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def test_a_stream_creates_a_table_and_appends_every_message(
    kafka_bootstrap, delta_env, mage_project, tmp_path,
):
    total = 5000
    topic = topic_with_messages(kafka_bootstrap, total)
    table = f'events_{uuid.uuid4().hex[:8]}'
    pipeline = make_pipeline(mage_project, topic, f'g_{uuid.uuid4().hex[:8]}', table)
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        assert manifest['pipelines'][0]['stream']['sinks'][0]['kind'] == 'delta'
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap, **delta_env)
        service.start()
        wait_for(lambda: len(ids_in(delta_env, table)) >= total, timeout=240)

        assert sorted(ids_in(delta_env, table)) == list(range(total))
        delta = loaded(delta_env, table)
        assert [(f.name, str(f.type)) for f in delta.schema().fields] == [
            ('id', 'PrimitiveType("long")'), ('amount', 'PrimitiveType("decimal(12,2)")'),
        ]
        streams = {c.get('mageml.stream') for c in delta.history() if c.get('operation') == 'WRITE'}
        assert streams == {f'{pipeline.uuid}.{pipeline.uuid}_lake'}, streams
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()


def positions_kept(env, table, stream, topic):
    """The sum of the next offsets the table's log keeps for the stream's partitions."""
    delta = loaded(env, table)
    if delta is None:
        return 0
    return sum(
        delta.transaction_version(f'mageml-{stream}-{topic}/{p}') or 0
        for p in range(PARTITIONS)
    )


def test_exactly_once_keeps_each_message_once_through_killed_engines(
    broker, delta_env, mage_project, tmp_path,  # noqa: F811
):
    total, kills = 20000, 3
    _, bootstrap = broker
    topic = new_topic(bootstrap)
    table = f'exact_{uuid.uuid4().hex[:8]}'
    pipeline = make_pipeline(mage_project, topic, f'g_{uuid.uuid4().hex[:8]}', table,
                             delivery='exactly_once')

    def kept():
        return positions_kept(delta_env, table, pipeline.uuid, topic)

    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        assert manifest['pipelines'][0]['stream']['delivery'] == 'exactly_once'
        binary = stream_service_binary()
        producer = produced_over_time(bootstrap, topic, total)
        reached = 0
        for kill in range(kills):
            service = RunningService(binary, directory, tmp_path / 'data',
                                     KAFKA_BOOTSTRAP=bootstrap, **delta_env)
            service.start()
            # Killed once this instance has committed: messages are arriving still, so files
            # of the next commit are being written.
            wait_for(lambda before=reached: kept() > before, timeout=180)
            reached = kept()
            service.process.kill()
            service.process.wait()
            print(f'killed {kill + 1}: {reached} of {total} kept')
        service = RunningService(binary, directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=bootstrap, **delta_env)
        service.start()
        producer.join()
        wait_for(lambda: kept() == total, timeout=300)

        ids = ids_in(delta_env, table)
        assert reached < total, 'the last kill came after the stream had kept all'
        assert sorted(set(ids)) == list(range(total)), 'a message was lost'
        assert len(ids) == total, f'{len(ids) - total} messages written twice'
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()
