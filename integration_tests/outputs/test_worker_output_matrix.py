"""
Every hard value of values.py returned by a block in a named Python worker, on pandas 2 and
on pandas 3, received by a block in MageML's Python (pandas 3) in a scheduled run: the run
completes, and what arrives is the value as returned, or what block-outputs.mdx says it
becomes (Q1 in the plan; I-983 was found this way by hand).
"""
import os
import shutil
import sys
from pathlib import Path

import pytest

from integration_tests.outputs.test_python_output_matrix import (
    DOCUMENTED,
    TYPE_ONLY,
    built,
)
from integration_tests.outputs.values import PRELUDE, VALUES
from integration_tests.workers.test_worker_pipelines import (
    pipeline_of,
    run,
    write_worker,
)

COMMON = ['pyarrow==26.0.0', 'polars==2.0.0', 'numpy>=2,<3']
WORKERS = {
    'values-pandas2': ['pandas==2.3.3', *COMMON],
    'values-pandas3': ['pandas==3.0.6', *COMMON],
}

# What a worker's output becomes, where it differs from MageML's Python (block-outputs.mdx).
WORKER_DOCUMENTED = {
    # A plan cannot cross processes: the worker runs it and sends the table.
    'polars_lazy': lambda original, back: back.equals(original.collect()),
}
# Outputs a worker refuses, with what its message must say.
REFUSED = {
    'generator': 'list(...)',
}
# The workers' Python (write_worker below).
WORKER_PYTHON = (3, 12)
if sys.version_info[:2] != WORKER_PYTHON:
    # A class defined in the block's file crosses with its bytecode, which only the same
    # Python runs: MageML on another version crashed reading it, and the worker now says so.
    REFUSED['custom_object'] = 'can go only to the same Python version'

SAME = '''
@transformer
def same(data, *args, **kwargs):
    return data
'''


@pytest.fixture(scope='module')
def project(mage_project, tmp_path_factory):
    from mage_ai.data_preparation import environments

    previous = os.environ.get(environments.ENVIRONMENTS_DIR_ENV)
    os.environ[environments.ENVIRONMENTS_DIR_ENV] = str(tmp_path_factory.mktemp('prepared'))
    folders = []
    for name, dependencies in WORKERS.items():
        folder = Path(mage_project, environments.WORKERS_DIR, name)
        folders.append(folder)
        write_worker(folder, name, '>=3.12,<3.13', dependencies)  # WORKER_PYTHON
        environments.prepare(environments.named_workers(mage_project)[name], log=lambda _: None)
    yield mage_project
    for folder in folders:
        shutil.rmtree(folder, ignore_errors=True)
    if previous is None:
        os.environ.pop(environments.ENVIRONMENTS_DIR_ENV, None)
    else:
        os.environ[environments.ENVIRONMENTS_DIR_ENV] = previous


def _plain(value):
    """A cell as plain Python: arrays and Arrow scalars as lists and values."""
    if hasattr(value, 'as_py'):
        return value.as_py()
    if hasattr(value, 'tolist') and not isinstance(value, (str, bytes)):
        return _plain(value.tolist())
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


def _cells(frame):
    return [[_plain(cell) for cell in row]
            for row in frame.astype(object).where(frame.notna(), None).values.tolist()]


def arrived_as_returned(name, original, back) -> bool:
    """The value as returned, across pandas versions: frames by their values and names."""
    import numpy as np
    import pandas as pd
    import polars as pl

    if name in WORKER_DOCUMENTED:
        return WORKER_DOCUMENTED[name](original, back)
    if name in DOCUMENTED:
        return DOCUMENTED[name](original, back)
    if name in TYPE_ONLY:
        return type(back).__name__ == type(original).__name__
    if isinstance(original, pd.DataFrame):
        if not isinstance(back, pd.DataFrame) or back.shape != original.shape:
            return False
        if list(map(str, back.columns)) != list(map(str, original.columns)):
            return False
        return _cells(back) == _cells(original)
    if isinstance(original, pd.Series):
        return isinstance(back, pd.Series) and back.tolist() == original.tolist()
    if isinstance(original, pl.DataFrame):
        return isinstance(back, pl.DataFrame) and back.to_dicts() == original.to_dicts()
    if isinstance(original, np.ndarray):
        return isinstance(back, np.ndarray) and np.array_equal(back, original)
    return back == original


@pytest.mark.parametrize('worker', list(WORKERS))
@pytest.mark.parametrize('name', list(VALUES))
def test_a_workers_output_reaches_mageml_as_returned(project, worker, name):
    from mage_ai.data_preparation.variable_manager import get_variable
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    load = PRELUDE + f'''

@data_loader
def load(*args, **kwargs):
    return {VALUES[name]}
'''
    pipeline = pipeline_of(project, [
        ('load', 'data_loader', worker, load),
        ('next', 'transformer', None, SAME),
    ])
    try:
        pipeline_run = run(pipeline)
        if name in REFUSED:
            assert pipeline_run.status == PipelineRun.PipelineRunStatus.FAILED
            errors = ' '.join(str((b.metrics or {}).get('error'))
                              for b in pipeline_run.block_runs)
            assert REFUSED[name] in errors, errors
            return
        assert pipeline_run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
            (b.block_uuid, b.status, (b.metrics or {}).get('error'))
            for b in pipeline_run.block_runs]
        after = next(u for u in pipeline.blocks_by_uuid if u.startswith('next'))
        back = get_variable(pipeline.uuid, after, 'output_0',
                            partition=pipeline_run.execution_partition)
        original = built(name)
        assert arrived_as_returned(name, original, back), (worker, name, type(back), back)
    finally:
        pipeline.delete()
