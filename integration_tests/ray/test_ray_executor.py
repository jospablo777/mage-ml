"""
Blocks on a real Ray cluster (HEAVY_BLOCKS.md): the compose Ray head has MageML from this
repository. A server process on its own PostgreSQL database sends a block to Ray; the job
runs `mage run` on the uploaded project, reads the run's variables from the same database
(Ray reaches it as postgres:5432), and its lines come back into the block's log. A block that
raises fails with Ray's reason and its traceback in the log.

The server runs in a subprocess: the test process's own database is SQLite, which a Ray
worker could not reach.
"""
import json
import os
import subprocess
import sys
import textwrap
import uuid

import psycopg2
import pytest

RAY = os.getenv('MAGE_TEST_RAY_URL')
pytestmark = pytest.mark.skipif(not RAY, reason='MAGE_TEST_RAY_URL is not set')
# PostgreSQL as the Ray head sees it, in the compose network.
RAY_DATABASE_HOST = os.getenv('MAGE_TEST_RAY_DATABASE_HOST', 'postgres:5432')

BLOCKS = {
    'train': '''
@data_loader
def train(*args, **kwargs):
    print(f"hello {kwargs['who']}")
    print('epoch 1 done')
    return [1, 2, 3]
''',
    'broken': '''
@data_loader
def broken(*args, **kwargs):
    raise ValueError('bad rows')
''',
}

SERVER = textwrap.dedent('''
    import json
    import logging
    import sys
    from pathlib import Path

    project, blocks = sys.argv[1], json.loads(sys.argv[2])
    from mage_ai.settings.repo import set_repo_path

    set_repo_path(project)
    from mage_ai.orchestration.db.database_manager import database_manager

    database_manager.run_migrations(log_level=logging.ERROR)
    from mage_ai.orchestration.db import db_connection

    db_connection.start_session()
    from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun, PipelineSchedule

    results = {}
    for name, code in blocks.items():
        pipeline = Pipeline.create(f'ray_{name}', repo_path=project)
        block = Block.create(name, 'data_loader', project, pipeline=pipeline)
        Path(block.file_path).write_text(code)
        pipeline = Pipeline.get(pipeline.uuid, repo_path=project)
        schedule = PipelineSchedule.create(name=name, pipeline_uuid=pipeline.uuid,
                                           repo_path=project)
        run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid,
                                 variables=dict(who='ray'))
        block_run = [b for b in run.block_runs if b.block_uuid == block.uuid][0]
        executor = ExecutorFactory.get_block_executor(pipeline, block.uuid,
                                                      block_run_id=block_run.id,
                                                      executor_type='ray')
        lines = []
        for level in ('info', 'warning', 'error'):
            def capture(message, *args, _log=getattr(executor.logger, level), **kwargs):
                lines.append(str(message))
                return _log(message, *args, **kwargs)
            setattr(executor.logger, level, capture)
        error = None
        try:
            executor.execute(block_run_id=block_run.id, pipeline_run_id=run.id,
                             global_vars=run.get_variables(), update_status=True,
                             analyze_outputs=False)
        except Exception as raised:
            error = str(raised)
        block_run.refresh()
        results[name] = dict(status=str(block_run.status.value), lines=lines, error=error)
    print('RESULTS ' + json.dumps(results))
''')


@pytest.fixture
def database(postgres_settings):
    name = f'mage_ray_{uuid.uuid4().hex[:8]}'
    admin = psycopg2.connect(**postgres_settings)
    admin.autocommit = True
    admin.cursor().execute(f'CREATE DATABASE {name}')
    user, password = postgres_settings['user'], postgres_settings['password']
    server = (f'postgresql://{user}:{password}@{postgres_settings["host"]}:'
              f'{postgres_settings["port"]}/{name}')
    yield server, f'postgresql://{user}:{password}@{RAY_DATABASE_HOST}/{name}'
    admin.cursor().execute(f'DROP DATABASE IF EXISTS {name} WITH (FORCE)')
    admin.close()


def test_blocks_run_on_ray_with_their_variables_logs_and_errors(database, tmp_path):
    server_url, ray_url = database
    project = tmp_path / 'ray_demo'
    project.mkdir()
    (project / 'metadata.yaml').write_text(textwrap.dedent(f'''
        project_type: standalone
        variables_dir: ~/.mage_data
        ray_executor_config:
          address: {RAY}
          poll_seconds: 0.5
          database_url_env: MAGE_TEST_RAY_DATABASE_URL
    '''))
    env = {k: v for k, v in os.environ.items()
           if k not in ('ENV', 'MAGE_DATA_DIR', 'MAGE_REPO_PATH', 'DEFAULT_EXECUTOR_TYPE')}
    env.update(HOME=str(tmp_path), MAGE_DATABASE_CONNECTION_URL=server_url,
               MAGE_TEST_RAY_DATABASE_URL=ray_url)
    finished = subprocess.run(
        [sys.executable, '-c', SERVER, str(project), json.dumps(BLOCKS)],
        capture_output=True, text=True, env=env, timeout=900, cwd=tmp_path,
    )
    found = [line for line in finished.stdout.splitlines() if line.startswith('RESULTS ')]
    assert found, finished.stdout[-3000:] + finished.stderr[-3000:]
    results = json.loads(found[0][len('RESULTS '):])

    train = results['train']
    assert train['error'] is None, train
    assert train['status'] == 'completed', train
    assert 'hello ray' in train['lines'] and 'epoch 1 done' in train['lines'], train['lines']
    assert any(line.startswith('Ray job mage-') for line in train['lines'])

    broken = results['broken']
    assert broken['status'] == 'failed', broken
    assert 'failed' in (broken['error'] or ''), broken
    assert any('ValueError: bad rows' in line for line in broken['lines']), broken['lines']
