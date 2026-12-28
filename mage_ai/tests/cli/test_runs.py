"""
`mage runs` and `mage logs` (mage_ai/cli/runs.py, CLI4) and their Rust versions
(rust/mageml_cli/src/runs.rs): list, show and logs print the same bytes from both on the
same database and log files; cancel and retry go through the API's code; logs read rotated
segments in time order with every line in full, filter by block, level and text, and -f
prints lines as they are written until the run ends.
"""
import json
import os
import shutil
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from unittest.mock import patch

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.orchestration.db import db_connection_url
from mage_ai.orchestration.db.models.schedules import (
    BlockRun,
    PipelineRun,
    PipelineSchedule,
)
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.cli.test_rust_cli import binary
from mage_ai.tests.factory import create_pipeline_with_blocks


def line(stamp: float, message, level='INFO', block=None) -> str:
    data = dict(level=level, message=message, timestamp=stamp)
    if block:
        data['block_uuid'] = block
    return f'2026-01-01T00:00:00 {json.dumps(data)}\n'


class RunsFixture(DBTestCase):
    def setUp(self):
        super().setUp()
        self.runner = CliRunner()
        suffix = abs(hash(self._testMethodName)) % 10 ** 8
        self.pipeline = create_pipeline_with_blocks(f'cli_runs_{suffix}', self.repo_path)
        self.addCleanup(shutil.rmtree, os.path.join(self.repo_path, 'pipelines',
                                                    self.pipeline.uuid), True)
        self.blocks = [b.uuid for b in self.pipeline.blocks_by_uuid.values()]
        self.schedule = PipelineSchedule.create(
            name='nightly ü', pipeline_uuid=self.pipeline.uuid, schedule_type='time',
            schedule_interval='@daily', status='active', repo_path=self.repo_path)
        start = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        self.done = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=start, status='completed', started_at=start,
            completed_at=datetime(2026, 1, 2, 3, 5, 10, 600000, tzinfo=timezone.utc))
        self.failed = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 1, 3, tzinfo=timezone.utc), status='failed',
            started_at=datetime(2026, 1, 3, tzinfo=timezone.utc),
            completed_at=datetime(2026, 1, 3, 2, 3, tzinfo=timezone.utc))
        # A run is created with a block run per block.
        for block_run in BlockRun.query.filter(BlockRun.pipeline_run_id == self.done.id):
            block_run.update(status='completed', started_at=start, completed_at=start,
                             attempt=1)
        failed_runs = BlockRun.query.filter(BlockRun.pipeline_run_id == self.failed.id).order_by(
            BlockRun.id).all()
        for index, block_run in enumerate(failed_runs):
            block_run.update(status='failed' if index == 0 else 'upstream_failed', attempt=2)
        # The error a block run of mage run keeps (I-1055).
        failed_runs[0].update(metrics=dict(error=(
            'Traceback (most recent call last):\n  File "load.py", line 3, in load\n'
            "    raise KeyError('store')\nKeyError: 'store' ü")))
        # What a block that needed more attempts keeps (F-50).
        BlockRun.query.filter(BlockRun.pipeline_run_id == self.done.id).first().update(
            metrics=dict(retries=dict(attempts=3, failed_seconds=1.25, waited_seconds=90.0)))
        # The run's logs: two blocks and the scheduler, one block log rotated.
        self.logs_root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.logs_root, True)
        patcher = patch.dict(os.environ, LOGS_DIR_PATH=self.logs_root)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.folder = os.path.join(self.logs_root, 'pipelines', self.pipeline.uuid, '.logs',
                                   self.done.execution_partition)
        os.makedirs(self.folder)
        first, second = self.blocks[0], self.blocks[1]
        with open(os.path.join(self.folder, f'{first}.log.1'), 'w', encoding='utf-8') as f:
            f.write(line(100.0, 'old part, before the rotation', block=first))
        with open(os.path.join(self.folder, f'{first}.log'), 'w', encoding='utf-8') as f:
            f.write(line(102.0, 'loaded 3 rows', block=first))
            f.write('Traceback (most recent call last):\n')
            f.write(line(105.0, 'it broke', level='ERROR', block=first))
        with open(os.path.join(self.folder, f'{second}.log'), 'w', encoding='utf-8') as f:
            f.write(line(103.0, 'two\nlines ü', block=second))
            f.write(line(104.0, {'rows': 3}, level='warning', block=second))
        with open(os.path.join(self.folder, 'scheduler.log'), 'w', encoding='utf-8') as f:
            f.write(line(101.0, 'Pipeline is alive.'))
        self.binary = binary()

    def cli(self, *args, **kwargs):
        return self.runner.invoke(app, list(args), catch_exceptions=False, **kwargs)

    def rust(self, *args, **kwargs):
        path = os.path.abspath(db_connection_url.split('sqlite:///', 1)[1])
        env = dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}',
                   MAGE_CLI_PYTHON='/nonexistent/python')
        return subprocess.run([self.binary, *args], capture_output=True, text=True, env=env,
                              cwd='/', timeout=60, **kwargs)


class RunsCliTest(RunsFixture):
    def test_list_and_show(self):
        answer = self.cli('runs', 'list', self.repo_path, '--pipeline', self.pipeline.uuid,
                          '--json')
        rows = json.loads(answer.output)['runs']
        self.assertEqual([r['id'] for r in rows], [self.failed.id, self.done.id])
        done = rows[1]
        self.assertEqual(done['duration_seconds'], 65)
        self.assertEqual(done['trigger'], dict(id=self.schedule.id, name='nightly ü'))
        self.assertEqual(rows[0]['blocks'], {'failed': 1, 'upstream_failed':
                                             len(self.blocks) - 1})
        text = self.cli('runs', 'list', self.repo_path, '--pipeline', self.pipeline.uuid).output
        self.assertIn('1m 05s', text)
        self.assertIn('2h 03m', text)
        self.assertIn(f'0/{len(self.blocks)} done, 1 failed', text)
        show = self.cli('runs', 'show', self.repo_path, str(self.failed.id)).output
        self.assertIn('Trigger:    nightly ü', show)
        self.assertIn('BLOCK', show)
        self.assertIn(f"\nError of {self.blocks[0]}:\n  Traceback (most recent call last):\n",
                      show)
        self.assertTrue(show.endswith("  KeyError: 'store' ü\n"), show)
        shown = json.loads(self.cli('runs', 'show', self.repo_path, str(self.failed.id),
                                    '--json').output)
        self.assertEqual([b['error'] is not None for b in shown['block_runs']],
                         [True] + [False] * (len(self.blocks) - 1))
        done = self.cli('runs', 'show', self.repo_path, str(self.done.id)).output
        self.assertIn(' needed 3 attempts: 1.2 s in failed ones and 90.0 s waiting', done)
        missing = self.cli('runs', 'show', self.repo_path, '999999')
        self.assertEqual(missing.exit_code, 4)
        self.assertEqual(self.cli('runs', 'list', self.repo_path, '--status', 'x').exit_code, 2)

    def test_an_exception_is_an_error_with_its_traceback(self):
        # logger.exception writes EXCEPTION, then the traceback as plain lines: a failed
        # sync's only error (I-1059).
        with open(os.path.join(self.folder, 'scheduler.log'), 'a', encoding='utf-8') as file:
            file.write(line(106.0, 'Fail to initialize block runs.', level='EXCEPTION'))
            file.write('Traceback (most recent call last):\n')
            file.write('SingerRuntimeError: the source is not reachable\n')
            file.write(line(107.0, 'Pipeline is done.'))
            file.write('a plain line after an info line\n')
        args = ['logs', self.repo_path, str(self.done.id), '--level', 'error']
        lines = self.cli(*args).output.splitlines()
        self.assertEqual([text.split(': ', 1)[1] for text in lines], [
            'it broke', 'Fail to initialize block runs.', 'Traceback (most recent call last):',
            'SingerRuntimeError: the source is not reachable',
        ])
        self.assertIn('EXCEPTION', lines[1])
        if self.binary is not None:
            rust = self.rust(*args)
            self.assertEqual((rust.returncode, rust.stdout), (0, '\n'.join(lines) + '\n'))

    def test_logs_in_time_order_over_rotated_segments(self):
        out = self.cli('logs', self.repo_path, str(self.done.id)).output.splitlines()
        messages = [o.split(': ', 1)[1] for o in out if ': ' in o]
        self.assertEqual(messages[:4], ['old part, before the rotation', 'Pipeline is alive.',
                                        'loaded 3 rows', 'Traceback (most recent call last):'])
        self.assertIn('{"rows":3}', messages)
        errors = self.cli('logs', self.repo_path, str(self.done.id), '--level', 'error').output
        self.assertEqual(errors.count('\n'), 1)
        self.assertIn('it broke', errors)
        tail = self.cli('logs', self.repo_path, str(self.done.id), '--tail', '1', '--json')
        self.assertEqual(json.loads(tail.output)['message'], 'it broke')

    def test_cancel_and_retry_go_through_the_api_code(self):
        running = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 1, 4, tzinfo=timezone.utc), status='running')
        with patch('mage_ai.api.resources.PipelineRunResource.stop_pipeline_run') as stop:
            answer = self.cli('runs', 'cancel', self.repo_path, str(running.id))
        self.assertEqual(answer.exit_code, 0, answer.output)
        stop.assert_called_once()
        self.assertIn('nothing to cancel',
                      self.cli('runs', 'cancel', self.repo_path, str(self.done.id)).output)

        answer = self.cli('runs', 'retry', self.repo_path, str(self.failed.id))
        self.assertEqual(answer.exit_code, 0, answer.output)
        statuses = {b.block_uuid: b.status.value for b in
                    BlockRun.query.filter(BlockRun.pipeline_run_id == self.failed.id)}
        self.assertTrue(all(s == 'initial' for s in statuses.values()), statuses)
        self.assertEqual(PipelineRun.get(self.failed.id).status.value, 'running')
        done = self.cli('runs', 'retry', self.repo_path, str(self.done.id))
        self.assertEqual(done.exit_code, 1)
        self.assertIn('nothing to retry', done.output)
        self.assertEqual(PipelineRun.get(self.done.id).status.value, 'completed')
        bad = self.cli('runs', 'retry', self.repo_path, str(self.failed.id), '--from-block',
                       'nosuch')
        self.assertEqual(bad.exit_code, 4)

    def test_rust_prints_the_same_bytes(self):
        if self.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed')
            self.skipTest('mage-cli is not built')
        project = self.repo_path
        for args in (
            ['runs', 'list', project, '--pipeline', self.pipeline.uuid],
            ['runs', 'list', project, '--pipeline', self.pipeline.uuid, '--json'],
            ['runs', 'list', project, '--status', 'failed', '--limit', '1'],
            ['runs', 'list', project, '--trigger', str(self.schedule.id), '--json'],
            ['runs', 'show', project, str(self.done.id)],
            ['runs', 'show', project, str(self.done.id), '--json'],
            ['runs', 'show', project, str(self.failed.id), '--json'],
            ['runs', 'show', project, str(self.failed.id)],
            ['runs', 'show', project, '999999'],
            ['logs', project, str(self.done.id)],
            ['logs', project, str(self.done.id), '--json'],
            ['logs', project, str(self.done.id), '--block', self.blocks[1]],
            ['logs', project, str(self.done.id), '--level', 'warning', '--json'],
            ['logs', project, str(self.done.id), '--grep', 'ROWS', '--tail', '1'],
            ['logs', project, str(self.failed.id)],
        ):
            with self.subTest(args=args):
                python = self.cli(*args)
                rust = self.rust(*args)
                self.assertEqual(rust.returncode, python.exit_code, rust.stderr)
                self.assertEqual(rust.stdout, python.stdout)

    def test_rust_follows_a_run_until_it_ends(self):
        if self.binary is None:
            self.skipTest('mage-cli is not built')
        running = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 1, 5, tzinfo=timezone.utc), status='running')
        folder = os.path.join(self.logs_root, 'pipelines', self.pipeline.uuid, '.logs',
                              running.execution_partition)
        os.makedirs(folder)
        log = os.path.join(folder, f'{self.blocks[0]}.log')
        with open(log, 'w', encoding='utf-8') as file:
            file.write(line(200.0, 'first', block=self.blocks[0]))
        path = os.path.abspath(db_connection_url.split('sqlite:///', 1)[1])
        process = subprocess.Popen(
            [self.binary, 'logs', self.repo_path, str(running.id), '-f'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd='/',
            env=dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}',
                     MAGE_CLI_PYTHON='/nonexistent/python'))
        try:
            time.sleep(1.5)
            with open(log, 'a', encoding='utf-8') as file:
                file.write(line(201.0, 'second', block=self.blocks[0]))
            time.sleep(1.5)
            running.update(status='completed')
            out, err = process.communicate(timeout=20)
        finally:
            if process.poll() is None:
                process.kill()
        self.assertEqual(process.returncode, 0, err)
        self.assertEqual([o.rsplit(': ', 1)[1] for o in out.splitlines()], ['first', 'second'])


class RunsWaitTest(RunsFixture):
    """mage runs wait, from both CLIs: the final line and exit code by how the run ended,
    a run that ends while waited for, and --timeout."""

    def test_finished_runs(self):
        for run, code, text in ((self.done, 0, 'completed in 1m 05s'),
                                (self.failed, 1, 'failed in 2h 03m')):
            with self.subTest(run=run.id):
                python = self.cli('runs', 'wait', self.repo_path, str(run.id))
                self.assertEqual(python.exit_code, code)
                self.assertIn(text, python.stdout)
                if self.binary:
                    rust = self.rust('runs', 'wait', self.repo_path, str(run.id))
                    self.assertEqual((rust.returncode, rust.stdout), (code, python.stdout))

    def test_a_run_that_ends_while_waited_for(self):
        if self.binary is None:
            self.skipTest('mage-cli is not built')
        running = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 1, 6, tzinfo=timezone.utc), status='running')
        path = os.path.abspath(db_connection_url.split('sqlite:///', 1)[1])
        process = subprocess.Popen(
            [self.binary, 'runs', 'wait', self.repo_path, str(running.id)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd='/',
            env=dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}',
                     MAGE_CLI_PYTHON='/nonexistent/python'))
        try:
            time.sleep(1.5)
            for block_run in BlockRun.query.filter(BlockRun.pipeline_run_id == running.id):
                block_run.update(status='completed')
            running.update(status='completed')
            out, err = process.communicate(timeout=20)
        finally:
            if process.poll() is None:
                process.kill()
        self.assertEqual(process.returncode, 0, err)
        self.assertIn(f'Run {running.id} completed', out)
        # Without a terminal, a line per change for CI logs.
        self.assertIn(f'run {running.id}: 0/', err)

    def test_timeout(self):
        running = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=datetime(2026, 1, 7, tzinfo=timezone.utc), status='running')
        python = self.cli('runs', 'wait', self.repo_path, str(running.id), '--timeout', '0')
        self.assertEqual(python.exit_code, 124)
        if self.binary:
            rust = self.rust('runs', 'wait', self.repo_path, str(running.id), '--timeout', '1')
            self.assertEqual(rust.returncode, 124)
            self.assertIn('still running after 1 s', rust.stderr)
            self.assertIn('mage help runs wait', rust.stderr)
