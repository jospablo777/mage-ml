"""
`mage backfills` (mage_ai/cli/backfills.py, CLI4): create says how many runs before anything
starts and refuses a range past the limit; run creates the runs; cancel stops them, also
for a backfill never started (cancel_backfill failed on its missing trigger).
"""
import json
import os
import shutil
from unittest.mock import patch

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.orchestration.db.models.schedules import Backfill, PipelineRun
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class BackfillsCliTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.runner = CliRunner()
        suffix = abs(hash(self._testMethodName)) % 10 ** 8
        self.pipeline = create_pipeline_with_blocks(f'cli_backfill_{suffix}', self.repo_path)
        self.addCleanup(shutil.rmtree, os.path.join(self.repo_path, 'pipelines',
                                                    self.pipeline.uuid), True)
        self.name = f'jan_{suffix}'

    def cli(self, *args):
        return self.runner.invoke(app, ['backfills', *args], catch_exceptions=False)

    def backfill(self):
        return Backfill.query.filter(Backfill.name == self.name).first()

    def test_create_then_run_then_cancel(self):
        answer = self.cli('create', self.repo_path, self.pipeline.uuid, '--name', self.name,
                          '--start', '2026-01-01', '--end', '2026-01-07',
                          '--var', 'region=north')
        self.assertEqual(answer.exit_code, 0, answer.output)
        backfill = self.backfill()
        self.assertIn(f'Created backfill {self.name} (id {backfill.id}) of '
                      f'{self.pipeline.uuid}: 7 runs, 2026-01-01T00:00 to 2026-01-07T00:00, '
                      'every 1 day.', answer.output)
        self.assertIn('Not started', answer.output)
        self.assertIsNone(backfill.status)
        self.assertEqual(backfill.variables, dict(region='north'))

        rows = json.loads(self.cli('list', self.repo_path, '--json').output)['backfills']
        mine = next(r for r in rows if r['id'] == backfill.id)
        self.assertEqual((mine['status'], mine['every']), ('not started', '1 day'))

        started = self.cli('run', self.repo_path, self.name)
        self.assertEqual(started.exit_code, 0, started.output)
        self.assertIn('7 runs', started.output)
        runs = PipelineRun.query.filter(PipelineRun.backfill_id == backfill.id).all()
        self.assertEqual(len(runs), 7)
        again = self.cli('run', self.repo_path, str(backfill.id))
        self.assertEqual(again.exit_code, 2)
        self.assertIn('ran already', again.output)

        cancelled = self.cli('cancel', self.repo_path, str(backfill.id))
        self.assertEqual(cancelled.exit_code, 0, cancelled.output)
        self.assertEqual(self.backfill().status, Backfill.Status.CANCELLED)
        self.assertTrue(all(
            run.status == PipelineRun.PipelineRunStatus.CANCELLED
            for run in PipelineRun.query.filter(PipelineRun.backfill_id == backfill.id)))

    def test_a_backfill_never_started_is_cancelled(self):
        self.cli('create', self.repo_path, self.pipeline.uuid, '--name', self.name,
                 '--start', '2026-01-01', '--end', '2026-01-02')
        answer = self.cli('cancel', self.repo_path, self.name)
        self.assertEqual(answer.exit_code, 0, answer.output)
        self.assertEqual(self.backfill().status, Backfill.Status.CANCELLED)

    def test_bad_ranges_say_so_and_write_nothing(self):
        with_env = {'MAGE_BACKFILL_MAX_RUNS': '10'}
        for args, expected in [
            (['--start', '2026-01-02', '--end', '2026-01-01'], 'comes before --start'),
            (['--start', 'yesterday', '--end', '2026-01-01'], 'is not a date'),
            (['--start', '2026-01-01', '--end', '2026-01-02', '--every', '0 day'],
             'a whole number and a unit'),
            (['--start', '2026-01-01', '--end', '2026-02-01'], 'more than 10 runs'),
        ]:
            with self.subTest(args):
                with patch.dict(os.environ, with_env):
                    answer = self.cli('create', self.repo_path, self.pipeline.uuid,
                                      '--name', self.name, *args)
                self.assertEqual(answer.exit_code, 2, answer.output)
                self.assertIn(expected, answer.output)
        self.assertIsNone(self.backfill())
        missing = self.cli('run', self.repo_path, 'no_such_backfill')
        self.assertEqual(missing.exit_code, 4)
