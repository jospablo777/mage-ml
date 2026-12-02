"""
Keyed state on Spark (transformWithState): a block with `state_key` keeps a value per key
between batches and across a restart from the checkpoint, as on the engine, and a timer it
sets fires when the key goes quiet.
"""
import json
import textwrap
import uuid
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer

from integration_tests.kafka.test_exported_stream import (  # noqa: F401 - fixtures
    SINK,
    SOURCE,
    consume,
    topics,
)
from integration_tests.spark.test_spark_stream import SPARK_ENVIRON, wait_until_idle

COUNT = '''
@transformer
def count(messages, *args, **kwargs):
    state, timers = kwargs['state'], kwargs['timers']
    out = [dict(card=key, quiet=True) for key in kwargs['fired']]
    for m in messages:
        key = str(m['card'])
        state[key] = state.get(key, 0) + 1
        if kwargs.get('alert_after_ms'):
            timers[key] = kwargs['watermark'] + kwargs['alert_after_ms']
        out.append(dict(m, payments=state[key]))
    return out
'''


def pipeline_with_state(project, topics, variables=None):  # noqa: F811
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'keyed_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, language, upstream=(), configuration=None):
        block = Block.create(f'{name}_{suffix}', kind, project, language=language,
                             pipeline=pipeline, configuration=configuration)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader',
                 SOURCE % dict(topic=topics[0], group=f'{name}_group'), 'yaml')
    counted = add('count', 'transformer', COUNT, 'python', [source],
                  configuration=dict(state_key='card'))
    add('sink', 'data_exporter', SINK % dict(topic=topics[1]), 'yaml', [counted])
    pipeline = Pipeline.get(pipeline.uuid, repo_path=project)
    if variables:
        pipeline.variables = variables
        pipeline.save()
    return pipeline


def payments(bootstrap, topic, ids):
    producer = KafkaProducer(bootstrap_servers=bootstrap,
                             value_serializer=lambda v: json.dumps(v).encode())
    for i in ids:
        producer.send(topic, value=dict(id=i, card=i % 3))
    producer.flush()
    producer.close()


def start(project, pipeline, spark_remote, checkpoint):
    from mage_ai.pipeline_services import spark_stream
    from mage_ai.pipeline_services.runtime import spark_runner

    plan = spark_stream.plan(project, pipeline.uuid)
    assert plan['state'] == dict(key='card', blocks=[f'{pipeline.uuid}_count'])
    return spark_runner.start(plan, spark_remote, checkpoint, environ=SPARK_ENVIRON)[1]


def per_card(messages):
    found = {}
    for m in messages:
        found.setdefault(m['card'], []).append(m['payments'])
    return {card: sorted(counts) for card, counts in found.items()}


def test_keyed_state_counts_per_key_and_continues_after_a_restart(
    kafka_bootstrap, spark_remote, mage_project, topics,  # noqa: F811
):
    pipeline = pipeline_with_state(mage_project, topics)
    checkpoint = f'/checkpoints/{uuid.uuid4().hex}'
    out = KafkaConsumer(topics[1], bootstrap_servers=kafka_bootstrap,
                        auto_offset_reset='earliest', enable_auto_commit=False, group_id=None)
    try:
        payments(kafka_bootstrap, topics[0], range(30))
        query = start(mage_project, pipeline, spark_remote, checkpoint)
        try:
            first = consume(out, 30)
            assert per_card(first) == {c: list(range(1, 11)) for c in range(3)}
            wait_until_idle(query)
        finally:
            query.stop()
        # The state came back from the checkpoint: the counts go on from 10.
        payments(kafka_bootstrap, topics[0], range(30, 36))
        query = start(mage_project, pipeline, spark_remote, checkpoint)
        try:
            second = consume(out, 6)
            assert per_card(second) == {c: [11, 12] for c in range(3)}
        finally:
            query.stop()
    finally:
        out.close()


def test_a_timer_fires_when_a_key_goes_quiet(
    kafka_bootstrap, spark_remote, mage_project, topics,  # noqa: F811
):
    pipeline = pipeline_with_state(mage_project, topics, variables=dict(alert_after_ms=2000))
    out = KafkaConsumer(topics[1], bootstrap_servers=kafka_bootstrap,
                        auto_offset_reset='earliest', enable_auto_commit=False, group_id=None)
    try:
        payments(kafka_bootstrap, topics[0], range(3))
        query = start(mage_project, pipeline, spark_remote, f'/checkpoints/{uuid.uuid4().hex}')
        try:
            found = consume(out, 6, timeout=90)
        finally:
            query.stop()
        quiet = sorted(m['card'] for m in found if m.get('quiet'))
        assert quiet == ['0', '1', '2'], found
        assert len([m for m in found if 'payments' in m]) == 3
    finally:
        out.close()
