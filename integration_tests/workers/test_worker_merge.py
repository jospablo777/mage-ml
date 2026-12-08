"""
Python workers that run as one in MageML runs (environments/merges.py): two workers whose
packages resolve at the same versions run in one merged environment, with the outputs they
have apart; a worker on another pandas runs apart, and the block's log says why; workers
whose packages resolve at the same versions but break each other when installed together
run apart too. Real uv, real environments, the scheduler's job path
(fusion_verify.run_in_process).
"""
import os
import shutil
from pathlib import Path

import pytest

from integration_tests.workers.test_worker_pipelines import (
    pipeline_of,
    run,
    write_worker,
)

SAME = ['pandas==2.3.3', 'pyarrow==22.0.0']
POLARS_ONLY = [f'polars=={__import__("importlib.metadata").metadata.version("polars")}']
OTHER = ['pandas==2.2.3', 'pyarrow==22.0.0']

LOAD = '''
import pandas as pd

@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({'x': range(1000), 'y': [i * 2 for i in range(1000)]})
'''
DOUBLE = '''
@transformer
def double(frame, *args, **kwargs):
    import sys
    print('python', sys.executable, flush=True)
    return frame.assign(z=frame['x'] + frame['y'])
'''


def _package(root: Path, name: str, body: str) -> str:
    """A one-module package built from source by uv; its file URL as a requirement."""
    folder = root / name
    (folder / 'src' / name).mkdir(parents=True)
    (folder / 'src' / name / '__init__.py').write_text(body)
    (folder / 'pyproject.toml').write_text(
        f'[project]\nname = "{name}"\nversion = "1.0"\nrequires-python = ">=3.12"\n\n'
        '[build-system]\nrequires = ["uv_build>=0.8,<0.12"]\n'
        'build-backend = "uv_build"\n'
    )
    return f'{name} @ {folder.as_uri()}'


# A package that refuses to load next to another, as a library can with a sibling's plugin
# or a pandas it was not written for (pandas 3 and feast).
CLASHY = """import importlib.util
if importlib.util.find_spec('spoiler') is not None:
    raise ImportError('clashy does not work next to spoiler')
"""


@pytest.fixture(scope='module')
def project(mage_project, tmp_path_factory):
    from mage_ai.data_preparation import environments

    previous = os.environ.get(environments.ENVIRONMENTS_DIR_ENV)
    os.environ[environments.ENVIRONMENTS_DIR_ENV] = str(tmp_path_factory.mktemp('prepared'))
    folders = []
    packages = tmp_path_factory.mktemp('packages')
    clashy = _package(packages, 'clashy', CLASHY)
    spoiler = _package(packages, 'spoiler', '')
    for name, dependencies in (('merge-a', SAME), ('merge-b', SAME), ('merge-old', OTHER),
                               ('merge-clashy', SAME + [clashy]),
                               ('merge-polars', POLARS_ONLY),
                               ('merge-spoiler', SAME + [spoiler])):
        folder = Path(mage_project, environments.WORKERS_DIR, name)
        folders.append(folder)
        write_worker(folder, name, '>=3.12,<3.13', dependencies)
        environments.prepare(environments.named_workers(mage_project)[name], log=lambda _: None)
    yield mage_project
    for folder in folders:
        shutil.rmtree(folder, ignore_errors=True)
    if previous is None:
        os.environ.pop(environments.ENVIRONMENTS_DIR_ENV, None)
    else:
        os.environ[environments.ENVIRONMENTS_DIR_ENV] = previous


def _log(pipeline_run, name):
    for block_run in pipeline_run.block_runs:
        if block_run.block_uuid.startswith(name):
            return block_run.logs.get('content') or ''
    return ''


def _frame(pipeline, pipeline_run, name):
    block = next(b for u, b in pipeline.blocks_by_uuid.items() if u.startswith(name))
    return block.get_outputs(execution_partition=pipeline_run.execution_partition)


def test_same_version_workers_run_as_one_with_the_same_outputs(project):
    from mage_ai.data_preparation.environments import merges
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    pipeline = pipeline_of(project, [
        ('load', 'data_loader', 'merge-a', LOAD),
        ('double', 'transformer', 'merge-b', DOUBLE),
    ])
    try:
        assert merges.refresh(pipeline, wait=True)
        status = merges.read_status(merges.group_key(
            merges.candidate_groups(merges.pipeline_workers(pipeline))[0]))
        assert status['state'] == 'ready', status

        merged = run(pipeline)
        assert merged.status == PipelineRun.PipelineRunStatus.COMPLETED
        log = _log(merged, 'double')
        assert 'run as one' in log, log

        os.environ[merges.MERGE_ENV] = 'off'
        try:
            apart = run(pipeline)
        finally:
            os.environ.pop(merges.MERGE_ENV, None)
        assert apart.status == PipelineRun.PipelineRunStatus.COMPLETED
        assert 'run as one' not in _log(apart, 'double')

        # The two runs ran in different interpreters and stored the same output.
        assert _log(merged, 'double') != _log(apart, 'double')
        assert str(_frame(pipeline, merged, 'double')) == str(_frame(pipeline, apart, 'double'))
    finally:
        pipeline.delete()


def test_a_worker_on_other_versions_runs_apart_and_says_why(project):
    from mage_ai.data_preparation.environments import merges
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    pipeline = pipeline_of(project, [
        ('load', 'data_loader', 'merge-a', LOAD),
        ('double', 'transformer', 'merge-old', DOUBLE),
    ])
    try:
        merges.refresh(pipeline, wait=True)
        pipeline_run = run(pipeline)
        assert pipeline_run.status == PipelineRun.PipelineRunStatus.COMPLETED
        log = _log(pipeline_run, 'double')
        assert 'run apart' in log, log
        assert 'pandas' in log, log
    finally:
        pipeline.delete()


def test_workers_whose_packages_break_each_other_run_apart_and_say_why(project):
    from mage_ai.data_preparation.environments import merges
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    pipeline = pipeline_of(project, [
        ('load', 'data_loader', 'merge-spoiler', LOAD),
        ('double', 'transformer', 'merge-clashy', DOUBLE.replace(
            "    import sys", "    import clashy  # noqa: F401\n    import sys")),
    ])
    try:
        merges.refresh(pipeline, wait=True)
        status = merges.read_status(merges.group_key(
            merges.candidate_groups(merges.pipeline_workers(pipeline))[0]))
        assert status['state'] == 'conflict', status
        assert 'clashy does not work next to spoiler' in status['reason'], status

        pipeline_run = run(pipeline)
        assert pipeline_run.status == PipelineRun.PipelineRunStatus.COMPLETED
        log = _log(pipeline_run, 'double')
        assert 'run apart' in log, log
        assert 'do not work together' in log, log
    finally:
        pipeline.delete()


def test_merged_blocks_read_tables_as_their_own_worker_would(project):
    """A pandas-only worker run as one with a Polars-only worker: the merged environment has
    both, and the pandas block received Polars tables (CI, 2026-12-08)."""
    from mage_ai.data_preparation.environments import merges
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    pipeline = pipeline_of(project, [
        ('load', 'data_loader', None, """
import polars as pl

@data_loader
def load(*args, **kwargs):
    return pl.DataFrame({'amount': [10.0, 20.0, 30.0]})
"""),
        ('in_pandas', 'transformer', 'merge-a', """
import pandas as pd

@transformer
def double(data, *args, **kwargs):
    assert isinstance(data, pd.DataFrame), type(data)
    return data.assign(doubled=data['amount'] * 2)
"""),
        ('in_polars', 'transformer', 'merge-polars', """
import polars as pl

@transformer
def total(data, *args, **kwargs):
    assert isinstance(data, pl.DataFrame), type(data)
    return data.select(pl.col('doubled').sum().alias('total'))
"""),
    ])
    try:
        merges.refresh(pipeline, wait=True)
        status = merges.read_status(merges.group_key(
            merges.candidate_groups(merges.pipeline_workers(pipeline))[0]))
        assert status['state'] == 'ready', status
        pipeline_run = run(pipeline)
        assert pipeline_run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
            (b.block_uuid, b.status, (b.metrics or {}).get('error'))
            for b in pipeline_run.block_runs]
        assert 'run as one' in _log(pipeline_run, 'in_pandas'), _log(pipeline_run, 'in_pandas')
    finally:
        pipeline.delete()
