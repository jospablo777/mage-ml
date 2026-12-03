"""
Run timelines and queue metrics (orchestration/run_timeline.py, server/run_metrics.py):
each block run's time waiting, queued and running from the scheduler's timestamps; the
scheduler records when it queues a block run and a retry clears it; the API, the command
line and the Prometheus collector report them.
"""
import asyncio
import textwrap
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.api.errors import ApiError
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.orchestration.run_timeline import short, summary, timeline
from mage_ai.tests.base_test import DBTestCase, TestCase

T0 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)


def at(seconds):
    return T0 + timedelta(seconds=seconds) if seconds is not None else None


def block_run(id, uuid, status, queued=None, started=None, completed=None, metrics=None):
    return SimpleNamespace(id=id, block_uuid=uuid, status=status, queued_at=at(queued),
                           started_at=at(started), completed_at=at(completed),
                           metrics=metrics)


class FakePipeline:
    def __init__(self, upstream):
        self.upstream = upstream

    def get_block(self, uuid):
        if uuid not in self.upstream:
            return None
        return SimpleNamespace(upstream_block_uuids=self.upstream[uuid])


class TimelineTest(TestCase):
    def run_of(self, block_runs, started=5, completed=None, status='completed'):
        return SimpleNamespace(id=7, pipeline_uuid='orders', status=status, created_at=at(0),
                               started_at=at(started), completed_at=at(completed),
                               block_runs=block_runs)

    def test_phases_follow_the_graph(self):
        record = timeline(self.run_of([
            block_run(1, 'load', 'completed', queued=6, started=9, completed=19),
            # Fused after load: no queue, starts as load ends.
            block_run(2, 'clean', 'completed', started=19, completed=24),
            # Waits for both, queued 4 s after the later one ended.
            block_run(3, 'export', 'completed', queued=28, started=40, completed=41),
            block_run(4, 'side', 'completed', queued=5, started=5, completed=7),
        ], completed=41), FakePipeline({
            'load': [], 'clean': ['load'], 'export': ['clean', 'side'], 'side': [],
        }), now=at(100))
        blocks = {b['block_uuid']: b for b in record['blocks']}
        self.assertEqual(
            {k: (b['waiting_seconds'], b['queued_seconds'], b['running_seconds'])
             for k, b in blocks.items()},
            {'load': (1.0, 3.0, 10.0), 'clean': (0.0, None, 5.0),
             'export': (4.0, 12.0, 1.0), 'side': (0.0, 0.0, 2.0)},
        )
        self.assertEqual(blocks['export']['ready_at'], at(24).isoformat())
        self.assertEqual([b['block_uuid'] for b in record['blocks']],
                         ['side', 'load', 'clean', 'export'])
        self.assertEqual(record['start_wait_seconds'], 5.0)
        self.assertEqual(record['duration_seconds'], 36.0)
        # Busy 5 to 7 and 9 to 24 and 40 to 41: 18 s of 36.
        self.assertEqual(record['idle_seconds'], 18.0)
        self.assertEqual(record['totals'],
                         {'waiting_seconds': 5.0, 'queued_seconds': 15.0,
                          'running_seconds': 18.0})
        self.assertEqual((record['slowest_block'], record['longest_wait_block']),
                         ('load', 'export'))
        self.assertEqual(
            summary(record),
            'Run 7 of orders: completed, 36.0 s; started 5.0 s after it was created; '
            'blocks waited 5.0 s, queued 15.0 s, ran 18.0 s; no block ran for 18.0 s.',
        )

    def test_unfinished_phases_count_up_to_now_and_reasons_are_named(self):
        record = timeline(self.run_of([
            block_run(1, 'load', 'completed', queued=5, started=5, completed=10),
            block_run(2, 'publish', 'initial', metrics={'approval': {
                'status': 'pending', 'requested_at': at(10).isoformat()}}),
            block_run(3, 'heavy', 'queued', queued=12, metrics={'waiting': 'memory'}),
            block_run(4, 'never', 'cancelled', completed=50),
        ], status='running'), FakePipeline({
            'load': [], 'publish': ['load'], 'heavy': ['load'], 'never': ['publish'],
        }), now=at(70))
        blocks = {b['block_uuid']: b for b in record['blocks']}
        self.assertEqual(blocks['publish']['waiting_seconds'], 60.0)
        self.assertEqual(blocks['publish']['waiting_reason'], 'approval (pending)')
        self.assertEqual((blocks['heavy']['waiting_seconds'], blocks['heavy']['queued_seconds']),
                         (2.0, 58.0))
        self.assertEqual(blocks['heavy']['waiting_reason'], 'memory')
        # Its upstream block never ended: no ready time, no phases.
        self.assertEqual((blocks['never']['ready_at'], blocks['never']['waiting_seconds'],
                          blocks['never']['running_seconds']), (None, None, None))
        self.assertEqual(record['duration_seconds'], 65.0)

    def test_dynamic_children_share_their_block_upstream(self):
        record = timeline(self.run_of([
            block_run(1, 'split', 'completed', queued=5, started=5, completed=8),
            block_run(2, 'work:0', 'completed', queued=9, started=9, completed=12),
            block_run(3, 'work:1', 'completed', queued=9, started=10, completed=15),
            block_run(4, 'merge', 'completed', queued=16, started=16, completed=17),
        ], completed=17), FakePipeline({'split': [], 'work': ['split'], 'merge': ['work']}),
            now=at(30))
        blocks = {b['block_uuid']: b for b in record['blocks']}
        self.assertEqual(blocks['work:1']['ready_at'], at(8).isoformat())
        self.assertEqual(blocks['merge']['ready_at'], at(15).isoformat())

    def test_short_durations(self):
        self.assertEqual([short(None), short(1.25), short(90), short(5400)],
                         ['not yet', '1.2 s', '1.5 min', '1.5 h'])


LOAD = '''
@data_loader
def load(*args, **kwargs):
    return [1, 2, 3]
'''

COUNT = '''
@transformer
def count(rows, *args, **kwargs):
    return len(rows)
'''


class TimelineRunTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        load = Block.create(f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path,
                            pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        count = Block.create(f'{self.pipeline.uuid}_count', 'transformer', self.repo_path,
                             pipeline=self.pipeline, upstream_block_uuids=[load.uuid])
        Path(count.file_path).write_text(textwrap.dedent(COUNT))
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)

    def finished_run(self):
        from mage_ai.orchestration.triggers.api import trigger_pipeline
        from mage_ai.tests.orchestration.test_approvals import step

        # Block by block, so each block run goes through the queue.
        self.pipeline.block_fusion = 'off'
        self.pipeline.save()
        run = trigger_pipeline(self.pipeline.uuid)
        step(run)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        return run

    def test_the_scheduler_records_when_it_queues_and_a_retry_clears_it(self):
        run = self.finished_run()
        for block_run in run.block_runs:
            self.assertIsNotNone(block_run.queued_at)
            self.assertLessEqual(block_run.queued_at, block_run.started_at)
        record = timeline(run, self.pipeline)
        for block in record['blocks']:
            for phase in ('waiting_seconds', 'queued_seconds', 'running_seconds'):
                self.assertGreaterEqual(block[phase], 0, (block['block_uuid'], phase))
        self.assertEqual([b['block_uuid'] for b in record['blocks']],
                         [f'{self.pipeline.uuid}_load', f'{self.pipeline.uuid}_count'])
        self.assertEqual(record['blocks'][1]['upstream_block_uuids'],
                         [f'{self.pipeline.uuid}_load'])

        BlockRun.reset_for_retry([b.id for b in run.block_runs])
        for block_run in run.block_runs:
            block_run.refresh()
            self.assertIsNone(block_run.queued_at)

    def test_the_api_and_the_command_line_show_the_timeline(self):
        from typer.testing import CliRunner

        from mage_ai.api.resources.PipelineRunTimelineResource import (
            PipelineRunTimelineResource,
        )
        from mage_ai.cli.main import app

        run = self.finished_run()
        resource = asyncio.run(PipelineRunTimelineResource.member(str(run.id), None))
        self.assertEqual(resource.model['pipeline_run_id'], run.id)
        self.assertEqual(len(resource.model['blocks']), 2)
        for pk in ('999999', 'x'):
            with self.assertRaises(ApiError):
                asyncio.run(PipelineRunTimelineResource.member(pk, None))

        with patch('mage_ai.cli.quality._approvals_setup', return_value=self.repo_path):
            result = CliRunner().invoke(app, ['run-timeline', self.repo_path, str(run.id)])
        self.assertEqual(result.exit_code, 0, result.output)
        lines = result.output.splitlines()
        self.assertTrue(lines[0].startswith(f'Run {run.id} of {self.pipeline.uuid}: '
                                            'completed'), lines[0])
        self.assertEqual(lines[1].split(), ['block', 'status', 'waited', 'queued', 'ran'])
        self.assertEqual(lines[2].split()[:2], [f'{self.pipeline.uuid}_load', 'completed'])

    def test_the_collector_reports_queues_and_window_quantiles(self):
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule
        from mage_ai.server.run_metrics import RunMetricsCollector

        schedule = PipelineSchedule.create(name='t', pipeline_uuid=self.pipeline.uuid,
                                           repo_path=self.repo_path)
        now = datetime.now(timezone.utc)
        done = PipelineRun.create(pipeline_schedule_id=schedule.id,
                                  pipeline_uuid=self.pipeline.uuid, create_block_runs=False,
                                  status=PipelineRun.PipelineRunStatus.COMPLETED)
        for queue, ran in ((1, 10), (3, 20), (2, 30)):
            BlockRun.create(pipeline_run_id=done.id, block_uuid='load:0',
                            status=BlockRun.BlockRunStatus.COMPLETED,
                            queued_at=now - timedelta(seconds=100),
                            started_at=now - timedelta(seconds=100 - queue),
                            completed_at=now - timedelta(seconds=100 - queue - ran))
        # Ended before the window: left out.
        BlockRun.create(pipeline_run_id=done.id, block_uuid='load',
                        status=BlockRun.BlockRunStatus.COMPLETED,
                        queued_at=now - timedelta(hours=3), started_at=now - timedelta(hours=3),
                        completed_at=now - timedelta(hours=2))
        running = PipelineRun.create(pipeline_schedule_id=schedule.id,
                                     pipeline_uuid=self.pipeline.uuid, create_block_runs=False,
                                     status=PipelineRun.PipelineRunStatus.RUNNING)
        for seconds in (40, 15):
            BlockRun.create(pipeline_run_id=running.id, block_uuid='count',
                            status=BlockRun.BlockRunStatus.QUEUED,
                            queued_at=now - timedelta(seconds=seconds))
        waiting = PipelineRun.create(pipeline_schedule_id=schedule.id,
                                     pipeline_uuid=self.pipeline.uuid, create_block_runs=False,
                                     status=PipelineRun.PipelineRunStatus.INITIAL)
        waiting.update(created_at=now - timedelta(seconds=300))

        families = {f.name: f for f in RunMetricsCollector().collect()}

        def values(name):
            return {tuple(s.labels.values()): s.value for s in families[name].samples
                    if s.labels.get('pipeline') == self.pipeline.uuid}

        p = self.pipeline.uuid
        self.assertEqual(values('mage_block_run_run_seconds'), {
            (p, 'load', '0.5'): 20.0, (p, 'load', '0.95'): 30.0, (p, 'load', '1'): 30.0,
        })
        self.assertEqual(values('mage_block_run_queue_seconds'), {
            (p, 'load', '0.5'): 2.0, (p, 'load', '0.95'): 3.0, (p, 'load', '1'): 3.0,
        })
        self.assertEqual(values('mage_block_runs_ended_in_window'), {(p, 'load'): 3})
        self.assertEqual(values('mage_block_runs_queued'), {(p,): 2})
        self.assertAlmostEqual(values('mage_block_run_oldest_queued_seconds')[(p,)], 40,
                               delta=5)
        self.assertEqual(values('mage_pipeline_runs_waiting'), {(p,): 1})
        self.assertAlmostEqual(values('mage_pipeline_run_oldest_waiting_seconds')[(p,)], 300,
                               delta=5)
