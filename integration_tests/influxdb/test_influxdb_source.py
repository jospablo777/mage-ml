"""
Both sources read with time_delay 2s: a window then ends 2 s in the past, after the points
written in it are visible (with no delay a query can pass a point that is still being
written, in both sources).

The InfluxDB source on the engine and in MageML's Python executor: the same points become
the same messages ({"data": {field: value}, "metadata": {time, measurement, tags}}); and the
engine, stopped while points are written, reads them after it starts again, from the end of
the last window its sinks took.
"""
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
from integration_tests.kafka.test_stream_conformance import Receiver


def write_points(influxdb, measurement, start, count):
    from influxdb_client import InfluxDBClient, Point
    from influxdb_client.client.write_api import SYNCHRONOUS

    with InfluxDBClient(url=influxdb['url'], token=influxdb['token'],
                        org=influxdb['org']) as client:
        now = time.time_ns()
        points = []
        for i in range(start, start + count):
            point = Point(measurement).tag('host', f'h{i % 3}').field('n', i)
            points.append(point.field('ratio', i / 4).time(now - (count - i + start) * 1000))
        client.write_api(write_options=SYNCHRONOUS).write(
            bucket=influxdb['bucket'], record=points)


def make_pipeline(project, influxdb, measurement, url):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'influx_src_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)
    source = Block.create(f'{name}_source', 'data_loader', project, language='yaml',
                          pipeline=pipeline)
    Path(source.file_path).write_text(textwrap.dedent(f'''\
        connector_type: influxdb
        url: {influxdb['url']}
        token: "{{{{ env_var('INFLUX_TOKEN') }}}}"
        org: {influxdb['org']}
        bucket: {influxdb['bucket']}
        filter_fn: r._measurement == "{measurement}"
        time_delay: 2s
        timeout_ms: 500
    '''))
    pipeline.add_block(source)
    sink = Block.create(f'{name}_sink', 'data_exporter', project, language='yaml',
                        pipeline=pipeline)
    Path(sink.file_path).write_text(f'connector_type: http\nurl: {url}\nallow_private: true\n')
    pipeline.add_block(sink, upstream_block_uuids=[source.uuid])
    return pipeline


def received(receiver):
    with receiver.lock:
        return [m for batch in receiver.by_key.values() for m in batch]


def wait_until(condition, timeout=60):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, 'timed out'
        time.sleep(0.2)


def python_messages(influxdb, measurement, count):
    """What MageML's Python source hands on for points written while it runs."""
    from mage_ai.streaming.sources.influxdb import InfluxDbSource

    source = InfluxDbSource(dict(
        connector_type='influxdb', url=influxdb['url'], token=influxdb['token'],
        org=influxdb['org'], bucket=influxdb['bucket'], time_delay='2s', timeout_ms=500,
        filter_fn=f'r._measurement == "{measurement}"',
    ))
    messages = []

    class Enough(Exception):
        pass

    def handler(batch):
        messages.extend(batch)
        if len(messages) >= count:
            raise Enough()

    def run():
        try:
            source.batch_read(handler)
        except Enough:
            pass

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    time.sleep(1.5)
    write_points(influxdb, measurement, 0, count // 2)
    thread.join(timeout=60)
    return messages


def key(message):
    # The points' times fall in one millisecond: each field's value tells them apart.
    return next(iter(message['data'].items()))


def test_the_engine_reads_what_python_reads_and_resumes_after_a_stop(
    mage_project, tmp_path, influxdb,
):
    measurement = f'm_{uuid.uuid4().hex[:8]}'
    python = python_messages(influxdb, measurement, 20)
    assert len(python) == 20

    engine_measurement = f'e_{uuid.uuid4().hex[:8]}'
    receiver = Receiver()
    pipeline = make_pipeline(mage_project, influxdb, engine_measurement, receiver.url)
    env = dict(INFLUX_TOKEN=influxdb['token'])
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            time.sleep(1.5)
            write_points(influxdb, engine_measurement, 0, 10)
            wait_until(lambda: len(received(receiver)) >= 20)
        finally:
            service.stop()
        first = received(receiver)

        # Points written while the service is stopped are read once it starts again.
        write_points(influxdb, engine_measurement, 10, 10)
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
        service.start()
        try:
            service.wait_running()
            wait_until(lambda: len(received(receiver)) >= 40)
        finally:
            service.stop()
        everything = received(receiver)
    finally:
        pipeline.delete()
        receiver.close()

    # The same shape and values as the Python source's, field by field.
    def shape(messages, measurement):
        return sorted(
            (next(iter(m['data'])), type(next(iter(m['data'].values()))).__name__,
             m['metadata']['measurement'] == measurement, sorted(m['metadata']['tags']))
            for m in messages
        )
    assert shape(first, engine_measurement) == shape(python, measurement)
    assert sorted(m['data'].get('n', -1) for m in first if 'n' in m['data']) == list(range(10))
    numbers = sorted(m['data']['n'] for m in everything if 'n' in m['data'])
    assert numbers == list(range(20))
    assert len(everything) == len({key(m) for m in everything}) == 40
