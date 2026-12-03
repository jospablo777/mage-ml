"""
The Kinesis source on the engine: records put after the service starts reach the sink;
records put while it is stopped are read after a restart from each shard's saved sequence;
after a reshard the child shards are read too.
"""
import json
import textwrap
import time
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kinesis.test_kinesis_sink import aws_environment, read_all


def make_pipeline(project, source_stream, sink_stream):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'kinesis_src_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml',
                          pipeline=pipeline)
    Path(source.file_path).write_text(f'connector_type: kinesis\nstream_name: {source_stream}\n')
    pipeline.add_block(source)
    sink = Block.create(f'{name}_sink', 'data_exporter', project, language='yaml',
                        pipeline=pipeline)
    Path(sink.file_path).write_text(textwrap.dedent(f'''\
        connector_type: kinesis
        stream_name: {sink_stream}
        partition_key: out
    '''))
    pipeline.add_block(sink, upstream_block_uuids=[source.uuid])
    return pipeline


def put(client, stream, ids):
    for start in range(0, len(ids), 200):
        client.put_records(StreamName=stream, Records=[
            {'Data': json.dumps({'id': i}).encode(), 'PartitionKey': f'k{i % 17}'}
            for i in ids[start:start + 200]
        ])


def wait_for_ids(client, stream, expected, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        found = {json.loads(r['Data'])['id'] for r in read_all(client, stream)}
        if found >= expected or time.monotonic() > deadline:
            return found
        time.sleep(1)


def make_stream(client, shards=2):
    name = f'it_{uuid.uuid4().hex[:12]}'
    client.create_stream(StreamName=name, ShardCount=shards)
    deadline = time.monotonic() + 60
    while client.describe_stream_summary(StreamName=name)[
            'StreamDescriptionSummary']['StreamStatus'] != 'ACTIVE':
        assert time.monotonic() < deadline
        time.sleep(0.2)
    return name


def test_shards_are_read_across_a_restart_and_a_reshard(
    mage_project, tmp_path, kinesis_url, kinesis_stream,
):
    client, source = kinesis_stream
    sink = make_stream(client)
    pipeline = make_pipeline(mage_project, source, sink)
    env = aws_environment(kinesis_url)
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            time.sleep(3)  # LATEST iterators taken before the first records
            put(client, source, list(range(300)))
            found = wait_for_ids(client, sink, set(range(300)))
            assert found >= set(range(300))
        finally:
            service.stop()

        put(client, source, list(range(300, 400)))
        client.update_shard_count(StreamName=source, TargetShardCount=4,
                                  ScalingType='UNIFORM_SCALING')
        deadline = time.monotonic() + 60
        while client.describe_stream_summary(StreamName=source)[
                'StreamDescriptionSummary']['StreamStatus'] != 'ACTIVE':
            assert time.monotonic() < deadline
            time.sleep(0.2)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            put(client, source, list(range(400, 600)))
            found = wait_for_ids(client, sink, set(range(600)), timeout=180)
        finally:
            service.stop()
    finally:
        pipeline.delete()
        client.delete_stream(StreamName=sink, EnforceConsumerDeletion=True)

    assert found == set(range(600))
    ids = [json.loads(r['Data'])['id'] for r in read_all(client, sink)]
    # At least once: a batch the sink took before a stop can come again, nothing more.
    assert len(ids) - len(set(ids)) <= 300
