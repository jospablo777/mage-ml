"""
docs/guides/pipelines/train-on-ray.mdx as written: the page's project settings (its address the
test's Ray head), its block and the block's executor_type in the pipeline's metadata.yaml; the
run is made as a trigger's would be and its block executed as the scheduler executes it, on
the compose Ray head (MageML from this repository, as the page's Dockerfile installs it).
"""
import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

from integration_tests.ray.test_ray_executor import (  # noqa: F401 (fixture)
    RAY,
    database,
)

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'pipelines' / 'train-on-ray.mdx'
pytestmark = pytest.mark.skipif(not RAY, reason='MAGE_TEST_RAY_URL is not set')

RUN = textwrap.dedent('''
    import json
    import logging
    import sys
    from pathlib import Path

    import yaml

    project, code, block_settings = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
    from mage_ai.settings.repo import set_repo_path

    set_repo_path(project)
    from mage_ai.orchestration.db.database_manager import database_manager

    database_manager.run_migrations(log_level=logging.ERROR)
    from mage_ai.orchestration.db import db_connection

    db_connection.start_session()
    from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule

    pipeline = Pipeline.create('price_model', repo_path=project)
    block = Block.create(block_settings['uuid'], block_settings['type'], project,
                         pipeline=pipeline)
    Path(block.file_path).write_text(code)
    # The page's block settings in the pipeline's metadata.yaml, as a user writes them.
    path = Path(pipeline.config_path)
    config = yaml.safe_load(path.read_text())
    for entry in config['blocks']:
        if entry['uuid'] == block_settings['uuid']:
            entry.update(block_settings)
    path.write_text(yaml.safe_dump(config))
    pipeline = Pipeline.get(pipeline.uuid, repo_path=project)
    schedule = PipelineSchedule.create(name='once', pipeline_uuid=pipeline.uuid,
                                       repo_path=project)
    run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid)
    block_run = [b for b in run.block_runs if b.block_uuid == block.uuid][0]
    executor = ExecutorFactory.get_block_executor(pipeline, block.uuid,
                                                  block_run_id=block_run.id)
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
    print('RESULT ' + json.dumps(dict(status=str(block_run.status.value), lines=lines,
                                      error=error, executor=type(executor).__name__)))
''')


def page_blocks(text):
    return {name: body + '\n' for name, body in
            re.findall(r'```(?:yaml|python|dockerfile) ([\w.]+)\n(.*?)\n```', text, re.DOTALL)}


def test_the_tutorial_runs_as_written(database, tmp_path):  # noqa: F811
    server_url, ray_url = database
    blocks = page_blocks(PAGE.read_text())
    assert set(blocks) == {'Dockerfile', 'metadata.yaml', 'fit_price_model.py', 'pipeline.yaml'}
    settings = yaml.safe_load(blocks['metadata.yaml'])
    settings['ray_executor_config']['address'] = RAY
    [block_settings] = yaml.safe_load(blocks['pipeline.yaml'])['blocks']
    assert block_settings['executor_type'] == 'ray'
    project = tmp_path / 'ray_demo'
    project.mkdir()
    (project / 'metadata.yaml').write_text(yaml.safe_dump(dict(
        project_type='standalone', variables_dir='~/.mage_data', **settings)))
    env = {k: v for k, v in os.environ.items()
           if k not in ('ENV', 'MAGE_DATA_DIR', 'MAGE_REPO_PATH', 'DEFAULT_EXECUTOR_TYPE')}
    env.update(HOME=str(tmp_path), MAGE_DATABASE_CONNECTION_URL=server_url,
               RAY_DATABASE_URL=ray_url)
    done = subprocess.run(
        [sys.executable, '-c', RUN, str(project), blocks['fit_price_model.py'],
         json.dumps(block_settings)],
        capture_output=True, text=True, env=env, timeout=900, cwd=tmp_path,
    )
    found = [line for line in done.stdout.splitlines() if line.startswith('RESULT ')]
    assert found, done.stdout[-3000:] + done.stderr[-3000:]
    result = json.loads(found[0][len('RESULT '):])
    assert result['executor'] == 'RayBlockExecutor', result
    assert result['error'] is None, result
    assert result['status'] == 'completed', result
    assert any(line.startswith('Ray job mage-') for line in result['lines']), result['lines']
    # The page's line: the seed makes the fit the same everywhere.
    shown = re.search(r'^fitted: .*$', PAGE.read_text(), re.M).group(0)
    assert shown in result['lines'], result['lines']
