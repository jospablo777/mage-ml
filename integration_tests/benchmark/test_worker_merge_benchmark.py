"""
Python workers in MageML runs (do_not_commit plan W1, docs/guides/pipelines/python-workers):
a 4-block pandas chain run fused, (a) in MageML's Python, (b) every block in one worker,
(c) alternating between two workers whose packages resolve at the same versions. (b)
against (a) is the cost of a worker block's file hops; (c) against (b) the cost of a second
environment (its warm process and cold start). Each setup runs twice: the first run
includes the workers' cold starts.

MAGE_BENCHMARK_ROWS sets the rows (1,000,000 by default). MAGE_BENCHMARK_RESULTS names a JSON
file for the timings. Runs only with MAGE_TEST_WORKER_BENCHMARK=1 (it prepares two uv
environments).
"""
import json
import os
import threading
import time
from pathlib import Path

import psutil
import pytest

from integration_tests.workers.test_worker_pipelines import pipeline_of, write_worker

pytestmark = pytest.mark.skipif(
    os.getenv('MAGE_TEST_WORKER_BENCHMARK') != '1',
    reason='set MAGE_TEST_WORKER_BENCHMARK=1',
)

ROWS = int(os.getenv('MAGE_BENCHMARK_ROWS', '1000000'))
DEPENDENCIES = ['pandas==2.3.3', 'pyarrow==22.0.0', 'numpy==2.3.5']

LOAD = f'''
import numpy as np
import pandas as pd

@data_loader
def load(*args, **kwargs):
    rng = np.random.default_rng(7)
    rows = {ROWS}
    return pd.DataFrame({{
        'order_id': np.arange(rows, dtype='int64'),
        'region': rng.choice(['north', 'south', 'east', 'west'], rows),
        'amount': rng.gamma(2.0, 40.0, rows).round(2),
        'units': rng.integers(1, 12, rows),
    }})
'''
CLEAN = '''
@transformer
def clean(frame, *args, **kwargs):
    return frame[frame['amount'] > 1].reset_index(drop=True)
'''
ENRICH = '''
@transformer
def enrich(frame, *args, **kwargs):
    return frame.assign(revenue=frame['amount'] * frame['units'])
'''
SUMMARY = '''
@transformer
def summary(frame, *args, **kwargs):
    return frame.groupby('region', as_index=False)['revenue'].sum()
'''


@pytest.fixture(scope='module')
def project(mage_project, tmp_path_factory):
    from mage_ai.data_preparation import environments

    previous = os.environ.get(environments.ENVIRONMENTS_DIR_ENV)
    os.environ[environments.ENVIRONMENTS_DIR_ENV] = str(tmp_path_factory.mktemp('prepared'))
    for name in ('bench-a', 'bench-b'):
        folder = Path(mage_project, environments.WORKERS_DIR, name)
        write_worker(folder, name, '>=3.12,<3.13', DEPENDENCIES)
        environments.prepare(environments.named_workers(mage_project)[name], log=lambda _: None)
    yield mage_project
    if previous is None:
        os.environ.pop(environments.ENVIRONMENTS_DIR_ENV, None)
    else:
        os.environ[environments.ENVIRONMENTS_DIR_ENV] = previous


class _Peak:
    """The most worker processes (the worker script in their command line) alive at once
    during a run, and their memory then: the run's jobs start them in processes of their
    own, so they are sampled while it runs."""

    def __init__(self):
        from mage_ai.data_preparation.environments.base import WORKER

        self.script = str(WORKER)
        self.processes = 0
        self.rss = 0
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)

    def sample(self):
        while not self.stop.is_set():
            found = []
            for process in psutil.process_iter(['cmdline']):
                try:
                    if self.script in ' '.join(process.info['cmdline'] or []):
                        found.append(process.memory_info().rss)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
            if len(found) > self.processes or sum(found) > self.rss:
                self.processes = max(self.processes, len(found))
                self.rss = max(self.rss, sum(found))
            self.stop.wait(0.2)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()


def _run(pipeline):
    from mage_ai.orchestration import fusion, fusion_verify
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.shared.dates import utc_now

    started = time.perf_counter()
    run = fusion_verify.run_in_process(
        fusion_verify._create_run(pipeline, fusion.BLOCK_FUSION_CHAINS, {}, utc_now()),
        log=lambda text: None,
    )
    seconds = time.perf_counter() - started
    assert run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
        (b.block_uuid, b.status) for b in run.block_runs]
    return seconds


def test_worker_setups(project, tmp_path):
    from mage_ai.data_preparation import warm_workers

    from mage_ai.data_preparation.environments import merges

    alternating = ['bench-a', 'bench-b', 'bench-a', 'bench-b']
    setups = {
        'mage_python': ([None, None, None, None], 'off'),
        'one_worker': (['bench-a'] * 4, 'off'),
        'two_workers_apart': (alternating, 'off'),
        'two_workers_merged': (alternating, 'on'),
    }
    results = dict(rows=ROWS)
    for name, (workers, merge) in setups.items():
        warm_workers.stop_all()
        os.environ[merges.MERGE_ENV] = merge
        pipeline = pipeline_of(project, [
            ('load', 'data_loader', workers[0], LOAD),
            ('clean', 'transformer', workers[1], CLEAN),
            ('enrich', 'transformer', workers[2], ENRICH),
            ('summary', 'transformer', workers[3], SUMMARY),
        ])
        if merge == 'on':
            merges.refresh(pipeline, wait=True)
        try:
            with _Peak() as peak:
                first = _run(pipeline)
                second = _run(pipeline)
        finally:
            pipeline.delete()
        os.environ.pop(merges.MERGE_ENV, None)
        results[name] = dict(first_seconds=round(first, 2), second_seconds=round(second, 2),
                             peak_worker_processes=peak.processes,
                             peak_worker_rss_mb=round(peak.rss / 1e6))
        print(f'\n{name}: first run {first:.2f} s, second {second:.2f} s, at most '
              f'{peak.processes} worker processes holding {peak.rss / 1e6:.0f} MB')
    if os.getenv('MAGE_BENCHMARK_RESULTS'):
        Path(os.environ['MAGE_BENCHMARK_RESULTS']).write_text(json.dumps(results, indent=2))
