"""
The Kinesis sink on the engine and in MageML's Python executor: a batch of more than 500
messages (PutRecords' limit) reaches the stream whole, each message one record of its JSON
with the configured partition key.
"""
import json
import textwrap
import urllib.request
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    TOKEN,
    RunningService,
    export_service,
    stream_service_binary,
)

MESSAGES = [{'id': i, 'city': 'Zürich 🚀' if i % 2 else 'Lima', 'n': i / 3}
            for i in range(1200)]


def aws_environment(kinesis_url):
    return dict(AWS_ACCESS_KEY_ID='test', AWS_SECRET_ACCESS_KEY='test',  # pragma: allowlist secret
                AWS_REGION='us-east-1', AWS_DEFAULT_REGION='us-east-1',
                AWS_ENDPOINT_URL_KINESIS=kinesis_url)


def read_all(client, stream):
    """Every record of the stream, from both shards."""
    found = []
    for shard in client.list_shards(StreamName=stream)['Shards']:
        iterator = client.get_shard_iterator(
            StreamName=stream, ShardId=shard['ShardId'], ShardIteratorType='TRIM_HORIZON',
        )['ShardIterator']
        while iterator:
            answer = client.get_records(ShardIterator=iterator, Limit=1000)
            found += answer['Records']
            if not answer['Records'] and answer.get('MillisBehindLatest', 0) == 0:
                break
            iterator = answer.get('NextShardIterator')
    return found


def make_pipeline(project, stream):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'kinesis_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml',
                          pipeline=pipeline)
    Path(source.file_path).write_text('connector_type: webhook\nanswer_within_seconds: 60\n')
    pipeline.add_block(source)
    sink = Block.create(f'{name}_sink', 'data_exporter', project, language='yaml',
                        pipeline=pipeline)
    Path(sink.file_path).write_text(textwrap.dedent(f'''\
        connector_type: kinesis
        stream_name: {stream}
        partition_key: orders
    '''))
    pipeline.add_block(sink, upstream_block_uuids=[source.uuid])
    return pipeline


def test_the_engine_puts_a_batch_past_500_records(
    mage_project, tmp_path, kinesis_url, kinesis_stream,
):
    client, stream = kinesis_stream
    pipeline = make_pipeline(mage_project, stream)
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 **aws_environment(kinesis_url))
        service.start()
        try:
            service.wait_running()
            request = urllib.request.Request(
                f'http://127.0.0.1:{service.port}/v1/streams/{pipeline.uuid}/messages',
                data=json.dumps(MESSAGES).encode(), method='POST',
                headers={'Authorization': f'Bearer {TOKEN}',
                         'Content-Type': 'application/json'})
            with urllib.request.urlopen(request, timeout=120) as response:
                assert response.status == 200
        finally:
            service.stop()
    finally:
        pipeline.delete()

    records = read_all(client, stream)
    assert sorted((json.loads(r['Data']) for r in records), key=lambda m: m['id']) == MESSAGES
    assert {r['PartitionKey'] for r in records} == {'orders'}


def test_the_python_sink_puts_a_batch_past_500_records(
    kinesis_url, kinesis_stream, monkeypatch,
):
    # I-681: one PutRecords call for the batch, which Kinesis refuses past 500 records.
    client, stream = kinesis_stream
    for key, value in aws_environment(kinesis_url).items():
        monkeypatch.setenv(key, value)
    from mage_ai.streaming.sinks.kinesis import KinesisSink

    sink = KinesisSink(dict(connector_type='kinesis', stream_name=stream,
                            partition_key='orders'))
    sink.batch_write([dict(m) for m in MESSAGES])
    records = read_all(client, stream)
    assert sorted((json.loads(r['Data']) for r in records), key=lambda m: m['id']) == MESSAGES
