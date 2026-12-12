"""
Sinks the engine has no connector for run as MageML's own sink classes in the service's
Python worker: a warehouse sink through generic_io (DuckDB here, its io_config.yaml profile
in the service's settings) and a sink written in Python, in an exported service fed by its
webhook. Each batch is written once the worker answers; a sink that fails is retried.
"""
import json
import textwrap
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    TOKEN,
    RunningService,
    export_service,
    stream_service_binary,
)

CUSTOM = '''
import json
import os

from mage_ai.streaming.sinks.base_python import BasePythonSink


@streaming_sink
class Lines(BasePythonSink):
    def init_client(self):
        self.path = os.environ['LINES_FILE']
        self.failed = os.path.exists(self.path + '.ok')

    def batch_write(self, messages):
        # The first batch fails once: the engine sends it again.
        if not self.failed:
            self.failed = True
            open(self.path + '.ok', 'w').close()
            raise RuntimeError('the first write fails')
        with open(self.path, 'a') as out:
            for message in messages:
                out.write(json.dumps(message) + '\\n')
'''


def make_pipeline(project):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'py_sinks_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, language, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language=language,
                             pipeline=pipeline)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader',
                 'connector_type: webhook\nanswer_within_seconds: 60\n', 'yaml')
    add('warehouse', 'data_exporter', textwrap.dedent('''\
        connector_type: duckdb
        profile: duckdb
        config:
          table_name: events
    '''), 'yaml', [source])
    add('lines', 'data_exporter', CUSTOM, 'python', [source])
    return pipeline


def post(service, pipeline, messages):
    request = urllib.request.Request(
        f'http://127.0.0.1:{service.port}/v1/streams/{pipeline}/messages',
        data=json.dumps(messages).encode(), method='POST',
        headers={'Authorization': f'Bearer {TOKEN}', 'Content-Type': 'application/json'},
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def test_warehouse_and_custom_python_sinks_run_on_the_engine(mage_project, tmp_path):
    import duckdb

    database = tmp_path / 'lake.duckdb'
    lines = tmp_path / 'lines.jsonl'
    pipeline = make_pipeline(mage_project)
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
        manifest = json.loads((Path(directory) / 'service.json').read_text())
        kinds = sorted(s['kind'] for s in manifest['pipelines'][0]['stream']['sinks'])
        assert kinds == ['python', 'python']
        service = RunningService(
            stream_service_binary(), directory, tmp_path / 'data',
            MAGE_TEST_DUCKDB_DATABASE=str(database), LINES_FILE=str(lines),
        )
        service.start()
        try:
            service.wait_running()
            first = post(service, pipeline.uuid, [{'id': 1, 'city': 'Zürich'},
                                                  {'id': 2, 'city': 'Lima'}])
            second = post(service, pipeline.uuid, [{'id': 3, 'city': None}])
            log = service.log.read_text()
        finally:
            service.stop()
    finally:
        pipeline.delete()

    assert (first, second) == (200, 200), log[-6000:]
    # Writable at once: the sink's worker ended with the service, its lock released (it
    # outlived the engine and held the file, I-777).
    with duckdb.connect(str(database)) as connection:
        rows = connection.execute('SELECT id, city FROM main.events ORDER BY id').fetchall()
    assert rows == [(1, 'Zürich'), (2, 'Lima'), (3, None)]
    written = [json.loads(line) for line in lines.read_text().splitlines()]
    assert [m['id'] for m in written] == [1, 2, 3]


SOURCE = '''
import time

from mage_ai.streaming.sources.base_python import BasePythonSource


@streaming_source
class Counter(BasePythonSource):
    def batch_read(self, handler):
        for start in range(0, 30, 10):
            handler([{'id': i, 'name': f'n{i}'} for i in range(start, start + 10)])
            time.sleep(0.2)
        while True:
            time.sleep(1)
'''


def test_a_source_written_in_python_runs_on_the_engine(mage_project, tmp_path):
    from integration_tests.kafka.test_stream_conformance import Receiver, wait_for
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    receiver = Receiver()
    name = f'py_source_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)
    source = Block.create(f'{name}_source', 'data_loader', mage_project, language='python',
                          pipeline=pipeline)
    Path(source.file_path).write_text(SOURCE)
    pipeline.add_block(source)
    sink = Block.create(f'{name}_sink', 'data_exporter', mage_project, language='yaml',
                        pipeline=pipeline)
    Path(sink.file_path).write_text(
        f'connector_type: http\nurl: {receiver.url}\nallow_private: true\n')
    pipeline.add_block(sink, upstream_block_uuids=[source.uuid])
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
        manifest = json.loads((Path(directory) / 'service.json').read_text())
        assert manifest['pipelines'][0]['stream']['source']['kind'] == 'python'
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data')
        service.start()
        try:
            service.wait_running()
            wait_for(lambda: len(receiver.ids()) >= 30, timeout=60)
        finally:
            service.stop()
    finally:
        pipeline.delete()
        receiver.close()
    assert receiver.ids() == list(range(30))


STEADY_SOURCE = '''
import time

from mage_ai.streaming.sources.base_python import BasePythonSource


@streaming_source
class Counter(BasePythonSource):
    def batch_read(self, handler):
        n = 0
        while True:
            handler([{'id': n}])
            n += 1
            time.sleep(0.02)
'''


def test_a_steady_python_source_runs_on_without_starting_over(mage_project, tmp_path):
    # The engine drops a read when a commit needs the source; the worker request dropped with
    # it killed the worker and the source in it, so a source counting up started from 0
    # about every half second: in 15 s ids never passed 24 and repeated.
    from integration_tests.kafka.test_stream_conformance import Receiver
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    receiver = Receiver()
    name = f'py_steady_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)
    source = Block.create(f'{name}_source', 'data_loader', mage_project, language='python',
                          pipeline=pipeline)
    Path(source.file_path).write_text(STEADY_SOURCE)
    pipeline.add_block(source)
    sink = Block.create(f'{name}_sink', 'data_exporter', mage_project, language='yaml',
                        pipeline=pipeline)
    Path(sink.file_path).write_text(
        f'connector_type: http\nurl: {receiver.url}\nallow_private: true\n')
    pipeline.add_block(sink, upstream_block_uuids=[source.uuid])
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
        service = RunningService(stream_service_binary(), directory, tmp_path / 'data')
        service.start()
        try:
            service.wait_running()
            time.sleep(8)
        finally:
            service.stop()
    finally:
        pipeline.delete()
        receiver.close()
    ids = receiver.ids()
    assert len(ids) > 200, len(ids)
    assert ids == list(range(len(ids))), f'{len(ids)} messages, largest id {max(ids)}'
