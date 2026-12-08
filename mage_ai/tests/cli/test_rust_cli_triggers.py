"""
The Rust CLI's `mage triggers list` and `show` (rust/mageml_cli/src/triggers.rs) against
the Python commands (mage_ai/cli/triggers.py), which are the reference: the same bytes on
the same database, for every kind of trigger; and its port of next_execution_date against
PipelineSchedule's over a matrix of intervals, start times, landing times and clocks.
"""
import itertools
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.orchestration.db import db_connection_url
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.cli.test_rust_cli import binary
from mage_ai.tests.factory import create_pipeline_with_blocks

INTERVALS = [
    '@once', '@always_on', '@hourly', '@daily', '@weekly', '@monthly', '*/15 * * * *',
    '0 9 * * 1', '30 2 1 * *', '0 0 * * 0', '5 4 * * mon-fri', '0 */6 * * *',
    '0 12 15 * 5', '59 23 L * *',
]
STARTS = [None, '2026-01-01 12:25:00', '2026-03-31 23:59:59', '2027-02-14 06:30:00',
          '2025-12-31 00:00:00']
NOWS = ['2026-03-18 10:42:17', '2026-03-31 23:59:59', '2026-12-31 23:30:00',
        '2026-02-28 00:00:00', '2027-02-14 06:30:00', '2026-01-04 23:59:59']


def utc(text):
    return None if text is None else datetime.strptime(text, '%Y-%m-%d %H:%M:%S').replace(
        tzinfo=timezone.utc)


class RustTriggersTest(DBTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.binary = binary()

    def setUp(self):
        super().setUp()
        if self.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed (rust/mageml_cli)')
            self.skipTest('mage-cli is not built')

    def test_next_runs_match_python_over_a_matrix(self):
        cases = []
        for interval, start, landing, now in itertools.product(
                INTERVALS, STARTS, (False, True), NOWS):
            cases.append(dict(interval=interval, start_time=start, landing=landing, now=now))
        answer = subprocess.run([self.binary, '__next-runs'], input=json.dumps(cases),
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(answer.returncode, 0, answer.stderr)
        rust = json.loads(answer.stdout)
        unsupported = []
        for case, got in zip(cases, rust):
            schedule = PipelineSchedule(
                schedule_type='time', schedule_interval=case['interval'],
                start_time=utc(case['start_time']),
                settings=dict(landing_time_enabled=case['landing']))
            expected = schedule.next_execution_date(now=utc(case['now']))
            expected = expected and expected.astimezone(timezone.utc).strftime(
                '%Y-%m-%dT%H:%M:%SZ')
            if got == 'unsupported':
                unsupported.append(case)
                continue
            with self.subTest(**case):
                self.assertEqual(got, expected)
        # Every one of these is computed natively; unsupported ones go to Python.
        self.assertEqual(unsupported, [])

    def test_list_and_show_are_the_python_commands_bytes(self):
        sales = create_pipeline_with_blocks('rust_cli_sales', self.repo_path)
        self.addCleanup(shutil.rmtree, os.path.join(self.repo_path, 'pipelines', sales.uuid),
                        True)
        made = []
        for index, (interval, status, kind, landing) in enumerate([
            ('@daily', 'active', 'time', False),
            ('@hourly', 'active', 'time', True),
            ('0 9 * * 1', 'active', 'time', False),
            ('@once', 'inactive', 'time', False),
            (None, 'inactive', 'api', False),
            (None, 'active', 'event', False),
            ('@monthly', 'inactive', 'time', False),
        ]):
            made.append(PipelineSchedule.create(
                name=f'trigger {index} ü', pipeline_uuid=sales.uuid, schedule_type=kind,
                schedule_interval=interval, status=status,
                start_time=datetime(2026, 1, 1, 12, 25, tzinfo=timezone.utc),
                settings=dict(landing_time_enabled=landing), repo_path=self.repo_path,
                description='Nightly totals' if index == 0 else None))
        PipelineRun.create(pipeline_schedule_id=made[0].id, pipeline_uuid=sales.uuid,
                           execution_date=datetime(2026, 1, 2, tzinfo=timezone.utc),
                           status='failed')
        path = os.path.abspath(db_connection_url.split('sqlite:///', 1)[1])
        env = dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}',
                   MAGE_CLI_PYTHON='/nonexistent/python')
        runner = CliRunner()

        for args in (['list'], ['list', '--json'], ['list', '--pipeline', sales.uuid],
                     ['list', '--status', 'active', '--json'], ['list', '--type=api'],
                     ['show', str(made[0].id)], ['show', str(made[1].id), '--json'],
                     ['show', 'trigger 4 ü', '--pipeline', sales.uuid]):
            with self.subTest(args=args):
                words = ['triggers', args[0], self.repo_path, *args[1:]]
                python = runner.invoke(app, words)
                # Python must not be needed: its interpreter does not exist here.
                rust = subprocess.run([self.binary, *words], capture_output=True, text=True,
                                      env=env, timeout=60, cwd='/')
                self.assertEqual(rust.returncode, python.exit_code, rust.stderr)
                self.assertEqual(rust.stdout, python.stdout)

        # Errors as Python's: unknown trigger, a bad choice.
        missing = subprocess.run([self.binary, 'triggers', 'show', self.repo_path, 'nosuch'],
                                 capture_output=True, text=True, env=env, cwd='/')
        self.assertEqual(missing.returncode, 4)
        self.assertIn('mage triggers list shows them', missing.stderr)
        bad = subprocess.run([self.binary, 'triggers', 'list', self.repo_path, '--status', 'x'],
                             capture_output=True, text=True, env=env, cwd='/')
        self.assertEqual(bad.returncode, 2)
        no_project = subprocess.run([self.binary, 'triggers', 'list', '/nonexistent/project'],
                                    capture_output=True, text=True, env=env, cwd='/')
        self.assertEqual(no_project.returncode, 4)

    def test_what_needs_python_goes_to_python(self):
        # The project platform: the Rust CLI hands the command over (here, to an interpreter
        # that does not exist, which it says).
        platform = os.path.join(self.repo_path, 'settings.yaml')
        with open(platform, 'w', encoding='utf-8') as file:
            file.write('projects: {}\n')
        self.addCleanup(os.remove, platform)
        answer = subprocess.run(
            [self.binary, 'triggers', 'list', self.repo_path],
            capture_output=True, text=True, cwd='/',
            env=dict(os.environ, MAGE_CLI_PYTHON='/nonexistent/python', MAGE_CLI_DEBUG='1'))
        self.assertEqual(answer.returncode, 127)
        self.assertIn('goes to the Python CLI: the project platform', answer.stderr)
        self.assertIn(sys.platform != 'win32' and 'MAGE_CLI_PYTHON' or '', answer.stderr)
