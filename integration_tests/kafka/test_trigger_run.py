"""
A triggered streaming run on the engine (R3 step 1): the executor a schedule starts runs the
pipeline on the local engine, which reads, writes and commits; and when the scheduler kills
the run's process, the engine stops instead of running on alone.
"""
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_exported_stream import committed, consume, produce
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    make_pipeline,
    out_consumer,
    topics,
    wait_for,
)

RUN = '''
import sys
from mage_ai.data_preparation.executors.streaming_pipeline_executor import (
    StreamingPipelineExecutor,
)
from mage_ai.data_preparation.models.pipeline import Pipeline

pipeline = Pipeline.get(sys.argv[1], repo_path=sys.argv[2])
StreamingPipelineExecutor(pipeline).execute(retry_config=dict(retries=0))
'''


def children(pid: int):
    found = subprocess.run(['pgrep', '-P', str(pid)], capture_output=True, text=True)
    return [int(line) for line in found.stdout.split()]


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A child that exited and was not reaped yet is no longer running.
    state = subprocess.run(['ps', '-o', 'stat=', '-p', str(pid)], capture_output=True,
                           text=True).stdout.strip()
    return bool(state) and not state.startswith('Z')


def test_a_triggered_run_runs_on_the_engine_and_stops_with_its_process(
    mage_project, kafka_bootstrap, topics, tmp_path,  # noqa: F811
):
    group = f'g_{uuid.uuid4().hex[:8]}'
    pipeline = make_pipeline(mage_project, topics, group)
    log_path = tmp_path / 'run.log'
    run = None
    try:
        produce(kafka_bootstrap, topics[0], range(200))
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )
        out = consume(out_consumer(kafka_bootstrap, topics[1]), 200, timeout=180)
        assert sorted(m['id'] for m in out) == list(range(200)), log_path.read_text()[-3000:]
        wait_for(lambda: committed(kafka_bootstrap, group, topics[0]) == 200)
        box = Path(mage_project) / '.mage' / 'triggers' / pipeline.uuid / '0' / 'box'
        assert (box / 'service.json').is_file()

        engines = children(run.pid)
        assert engines, 'the run started no engine'
        run.send_signal(signal.SIGKILL)
        run.wait()
        deadline = time.monotonic() + 10
        while any(alive(pid) for pid in engines):
            assert time.monotonic() < deadline, 'the engine runs on after its run was killed'
            time.sleep(0.2)
    finally:
        if run and run.poll() is None:
            run.kill()
        pipeline.delete()


def test_a_run_with_secrets_written_in_its_settings_runs_on_the_engine(
    mage_project, kafka_bootstrap, topics, postgres_settings, pg, tmp_path,  # noqa: F811
):
    """
    A password written in a sink's YAML ran on Python: the export refuses it for an image.
    A run on this machine passes it to the engine through its environment instead, and the
    build keeps no copy of it (R3 step 4).
    """
    import textwrap

    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    suffix = uuid.uuid4().hex[:8]
    table = f'literal_{suffix}'
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE public.{table} (id integer, name text)')
    pg.commit()
    pipeline = Pipeline.create(f'literal_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)

    def add(name, kind, code, upstream=()):
        block = Block.create(f'literal_{suffix}_{name}', kind, mage_project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        batch_size: 100
        timeout_ms: 200
    ''')
    password = postgres_settings['password']
    add('sink', 'data_exporter', f'''
        connector_type: postgres
        host: {postgres_settings['host']}
        port: {postgres_settings['port']}
        database: {postgres_settings['dbname']}
        username: {postgres_settings['user']}
        password: '{password}'
        schema: public
        table: {table}
    ''', [source])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        produce(kafka_bootstrap, topics[0], range(50))
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )

        def rows():
            with pg.cursor() as cursor:
                cursor.execute(f'SELECT count(*) FROM public.{table}')
                found = cursor.fetchone()[0]
            pg.commit()
            return found

        wait_for(lambda: rows() == 50, timeout=180)
        assert 'runs on the engine' in log_path.read_text()
        box = Path(mage_project) / '.mage' / 'triggers' / pipeline.uuid / '0' / 'box'
        import json

        manifest = json.loads((box / 'service.json').read_text())
        [sink] = [s for p in manifest['pipelines'] for s in p['stream']['sinks']]
        # A reference to the engine's environment, not the password.
        assert sink['config']['password'] == {
            '$parts': [{'env': f'MAGE_LOCAL_LITERAL_{suffix.upper()}_SINK_PASSWORD'}]}
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()
        with pg.cursor() as cursor:
            cursor.execute(f'DROP TABLE IF EXISTS public.{table}')
        pg.commit()


def test_a_run_whose_stream_stops_fails_with_its_reason(
    mage_project, kafka_bootstrap, topics, postgres_settings, tmp_path,  # noqa: F811
):
    """
    A stream that stops on an error that needs a person (here the database refuses the
    password) stops the engine, and so fails the run with the stream's reason; the engine
    kept serving a stopped stream, and the run showed as running for good (I-789).
    """
    import textwrap

    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    suffix = uuid.uuid4().hex[:8]
    pipeline = Pipeline.create(f'refused_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)

    def add(name, kind, code, upstream=()):
        block = Block.create(f'refused_{suffix}_{name}', kind, mage_project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        batch_size: 100
        timeout_ms: 200
    ''')
    add('sink', 'data_exporter', f'''
        connector_type: postgres
        host: {postgres_settings['host']}
        port: {postgres_settings['port']}
        database: {postgres_settings['dbname']}
        username: {postgres_settings['user']}
        password: "{{{{ env_var('WRONG_PASSWORD') }}}}"
        schema: public
        table: refused_{suffix}
    ''', [source])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        produce(kafka_bootstrap, topics[0], range(5))
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         WRONG_PASSWORD='not-the-password',
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )
        code = run.wait(timeout=240)
        text = log_path.read_text()
        assert code != 0, text[-3000:]
        assert 'Stopping: stream' in text and 'password' in text.lower(), text[-3000:]
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()
