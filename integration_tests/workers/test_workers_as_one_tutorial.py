"""
docs/guides/pipelines/workers-as-one.mdx as written: its two workers and two blocks, taken
from the page, run as one in a pipeline run with the log line the page shows; with pandas
changed in one worker, they run apart with the page's reason. Real uv and environments.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from integration_tests.workers.test_worker_pipelines import pipeline_of, run

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'pipelines' / 'workers-as-one.mdx'


def page():
    return PAGE.read_text(encoding='utf-8')


def files():
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:toml|python) ([\w./]+)\n(.*?)\n```', page(), re.DOTALL)}


def shown(after: str) -> str:
    """The text block that follows the paragraph containing after."""
    text = page()
    start = text.index(after)
    return re.search(r'```text\n(.*?)\n```', text[start:], re.DOTALL).group(1)


def _log(pipeline_run, name):
    for block_run in pipeline_run.block_runs:
        if block_run.block_uuid.startswith(name):
            return block_run.logs.get('content') or ''
    return ''


@pytest.fixture
def project(mage_project, tmp_path):
    from mage_ai.data_preparation import environments

    previous = os.environ.get(environments.ENVIRONMENTS_DIR_ENV)
    os.environ[environments.ENVIRONMENTS_DIR_ENV] = str(tmp_path / 'prepared')
    folders = []
    for name, code in files().items():
        if name.startswith('python_workers/'):
            path = Path(mage_project, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(code)
            subprocess.run(['uv', 'lock', '--project', str(path.parent)], check=True,
                           capture_output=True)
            folders.append(path.parent)
    yield mage_project
    for folder in folders:
        shutil.rmtree(folder, ignore_errors=True)
    if previous is None:
        os.environ.pop(environments.ENVIRONMENTS_DIR_ENV, None)
    else:
        os.environ[environments.ENVIRONMENTS_DIR_ENV] = previous


def _pipeline(project):
    code = files()
    return pipeline_of(project, [
        ('load_orders', 'data_loader', 'loading', code['load_orders.py']),
        ('add_tax', 'transformer', 'features', code['add_tax.py']),
    ])


def test_the_tutorial_runs_as_one_then_apart(project):
    from mage_ai.data_preparation import environments
    from mage_ai.data_preparation.environments import merges
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    for name in ('loading', 'features'):
        environments.prepare(environments.named_workers(project)[name], log=lambda _: None)
    pipeline = _pipeline(project)
    try:
        merges.refresh(pipeline, wait=True)
        description = merges.describe(pipeline)
        assert [g['state'] for g in description['groups']] == ['ready'], description
        pipeline_run = run(pipeline)
        assert pipeline_run.status == PipelineRun.PipelineRunStatus.COMPLETED
        assert shown('open `add_tax`') in _log(pipeline_run, 'add_tax')

        # Step 5: pandas changed in the features worker.
        features = Path(project, 'python_workers', 'features', 'pyproject.toml')
        features.write_text(features.read_text().replace('pandas==2.3.3', 'pandas==2.2.3'))
        subprocess.run(['uv', 'lock', '--project', str(features.parent)], check=True,
                       capture_output=True)
        environments.prepare(environments.named_workers(project)['features'],
                             log=lambda _: None)
        pipeline = _pipeline(project)
        merges.refresh(pipeline, wait=True)
        apart = run(pipeline)
        assert apart.status == PipelineRun.PipelineRunStatus.COMPLETED
        expected = shown('## 5.').split(' apart: ', 1)[1]
        log = _log(apart, 'add_tax')
        assert 'run apart: ' + expected in log, log
    finally:
        pipeline.delete()
