"""
`mage health` (rust/mageml_cli/src/health.rs, tui.rs; CLI2): the state and its reasons from
a pipeline's runs, the failing blocks with their last error from the logs, the triggers;
--json and --once end with 3 when the pipeline is failing or degraded; the dashboard runs in
a terminal, quits on q and leaves the terminal as it was. Without the Rust CLI the Python
command says what to install.
"""
import dataclasses
import json
import os
import re
import select
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.data_preparation.models.triggers import SettingsConfig
from mage_ai.orchestration.db import db_connection_url
from mage_ai.orchestration.db.models.schedules import (
    BlockRun,
    PipelineRun,
    PipelineSchedule,
)
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.cli.test_rust_cli import binary
from mage_ai.tests.factory import create_pipeline_with_blocks

TRIGGERS_RS = os.path.join(os.path.dirname(__file__), '..', '..', '..', 'rust', 'mageml_cli',
                           'src', 'triggers.rs')


def rust_names(source: str, name: str) -> set:
    found = re.search(rf'const {name}: \[&str; \d+\] = \[(.*?)\];', source, re.S)
    if found is None:
        raise AssertionError(f'{name} is not in triggers.rs')
    return set(re.findall(r'"([^"]+)"', found.group(1)))


class SettingNamesTest(unittest.TestCase):
    def test_the_rust_setting_names_are_those_of_settings_config(self):
        # mage health checks settings in Rust (triggers.rs settings_problem). A setting added
        # to SettingsConfig and not there would make every trigger using it "degraded:
        # unknown setting"; one removed would go unnoticed.
        with open(TRIGGERS_RS, encoding='utf-8') as file:
            source = file.read()
        rust = (rust_names(source, 'FLAG_SETTINGS') | rust_names(source, 'OTHER_SETTINGS')
                | rust_names(source, 'IGNORED_SETTINGS'))
        python = {field.name for field in dataclasses.fields(SettingsConfig)}
        # parse_config drops the editor's mark of an invalid cron before loading.
        python.add('invalid_schedule_interval')
        self.assertEqual(rust, python)

        from mage_ai.data_preparation.models.triggers import FLAG_SETTINGS
        self.assertEqual(rust_names(source, 'FLAG_SETTINGS'), set(FLAG_SETTINGS))


class HealthTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.binary = binary()
        if self.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed')
            self.skipTest('mage-cli is not built')
        suffix = abs(hash(self._testMethodName)) % 10 ** 8
        self.pipeline = create_pipeline_with_blocks(f'cli_health_{suffix}', self.repo_path)
        self.addCleanup(shutil.rmtree, os.path.join(self.repo_path, 'pipelines',
                                                    self.pipeline.uuid), True)
        self.schedule = PipelineSchedule.create(
            name='hourly', pipeline_uuid=self.pipeline.uuid, schedule_type='time',
            schedule_interval='@hourly', status='active', repo_path=self.repo_path,
            start_time=datetime.now(timezone.utc) - timedelta(days=3))
        self.logs_root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.logs_root, True)
        patcher = patch.dict(os.environ, LOGS_DIR_PATH=self.logs_root)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_of(self, status, hours_ago, seconds=30):
        start = datetime.now(timezone.utc) - timedelta(hours=hours_ago)
        run = PipelineRun.create(
            pipeline_schedule_id=self.schedule.id, pipeline_uuid=self.pipeline.uuid,
            execution_date=start, status=status, started_at=start,
            completed_at=start + timedelta(seconds=seconds))
        run.update(created_at=start)
        return run

    def fail_block(self, run, message):
        block_run = (BlockRun.query.filter(BlockRun.pipeline_run_id == run.id)
                     .order_by(BlockRun.id).first())
        block_run.update(status='failed', completed_at=run.completed_at)
        folder = os.path.join(self.logs_root, 'pipelines', self.pipeline.uuid, '.logs',
                              run.execution_partition)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, f'{block_run.block_uuid}.log'), 'w',
                  encoding='utf-8') as file:
            for level, text in (('INFO', 'start'), ('ERROR', message), ('INFO', 'end')):
                file.write('2026-01-01T00:00:00 ' + json.dumps(dict(
                    level=level, message=text, timestamp=time.time(),
                    block_uuid=block_run.block_uuid)) + '\n')
        return block_run.block_uuid

    def env(self):
        path = os.path.abspath(db_connection_url.split('sqlite:///', 1)[1])
        return dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{path}',
                    MAGE_CLI_PYTHON='/nonexistent/python')

    def health(self, *flags):
        return subprocess.run(
            [self.binary, 'health', self.repo_path, self.pipeline.uuid, *flags],
            capture_output=True, text=True, env=self.env(), cwd='/', timeout=60)

    def test_failing_names_the_block_and_its_error(self):
        for hours in (5, 4, 3):
            self.run_of('completed', hours, seconds=hours * 10)
        failed = self.run_of('failed', 1)
        block = self.fail_block(failed, "KeyError: 'store'\nTraceback ...")
        answer = self.health('--json')
        self.assertEqual(answer.returncode, 3, answer.stderr)
        health = json.loads(answer.stdout)
        self.assertEqual(health['state'], 'failing')
        self.assertIn(f'({failed.id}) failed', health['reasons'][0])
        self.assertEqual(health['runs']['completed_30d'], 3)
        self.assertEqual(health['runs']['p50_seconds'], 40)
        self.assertEqual(health['runs']['success_rate_7d'], 0.75)
        self.assertEqual(health['failing_blocks'][0]['block'], block)
        self.assertEqual(health['failing_blocks'][0]['last_error'], "KeyError: 'store'")
        self.assertEqual([t['name'] for t in health['triggers']], ['hourly'])
        text = self.health('--once')
        self.assertEqual(text.returncode, 3)
        self.assertIn('FAILING', text.stdout)
        self.assertIn("KeyError: 'store'", text.stdout)
        self.assertIn('+++x', text.stdout)

    def test_a_failed_mage_run_shows_its_kept_error_and_how_to_see_it(self):
        # mage run prints to a terminal: no log lines, the block run keeps the error (I-1054).
        failed = self.run_of('failed', 1)
        failed.update(metrics=dict(command_line=dict(host='h', pid=1)))
        block_run = (BlockRun.query.filter(BlockRun.pipeline_run_id == failed.id)
                     .order_by(BlockRun.id).first())
        block_run.update(status='failed', completed_at=failed.completed_at, metrics=dict(
            error='Traceback (most recent call last):\n  File "load.py", line 3, in load\n'
                  "    raise KeyError('store')\nKeyError: 'store'\nBlock load failed."))
        health = json.loads(self.health('--json').stdout)
        self.assertEqual(health['failing_blocks'][0]['last_error'], "KeyError: 'store'")
        text = self.health('--once').stdout
        self.assertIn(f'mage runs show {self.repo_path} {failed.id}', text)
        self.assertIn(f'mage run {self.repo_path} {self.pipeline.uuid}', text)
        self.assertNotIn('mage logs', text)

    def test_recovered_is_degraded_and_quiet_is_healthy(self):
        self.run_of('failed', 30)
        self.run_of('completed', 1)
        answer = self.health('--json')
        self.assertEqual((answer.returncode, json.loads(answer.stdout)['state']),
                         (3, 'degraded'))

    def test_a_late_hourly_trigger_is_degraded(self):
        self.run_of('completed', 10)
        health = json.loads(self.health('--json').stdout)
        self.assertEqual(health['state'], 'degraded')
        self.assertIn('no successful run in two intervals', health['reasons'][0])

    def test_a_trigger_whose_settings_the_scheduler_cannot_read_is_degraded(self):
        # The scheduler fails such a trigger on every pass and says so only in its log; health
        # names it, by the rules SettingsConfig reads settings with.
        from mage_ai.data_preparation.models.triggers import SettingsConfig

        self.run_of('completed', 0.2)
        cases = [
            dict(timeout='10m'), dict(timeout=True), dict(timeout=1.5), dict(timeout=-5),
            dict(pipeline_run_limit=-1), dict(pipeline_run_limit='two'),
            dict(skip_if_previous_running='maybe'), dict(allow_blocks_to_fail=2),
            dict(landing_time_enabled=[]), dict(create_initial_pipeline_run=1.0),
            dict(timeout_status='done'), dict(timeout_status=5), dict(earth=1),
            dict(timeout="it's"), dict(timeout='a\\b\nc'),
            dict(earth=None), dict(timeout='600', timeout_status='Cancelled '),
            dict(timeout=' '), dict(timeout=600.0), dict(pipeline_run_limit='2'),
            dict(skip_if_previous_running=' Yes'), dict(allow_blocks_to_fail=0),
            dict(landing_time_enabled='off'), dict(timeout_status=''),
            dict(invalid_schedule_interval=True), dict(after_pipeline='p', after_status='x'),
            dict(skip_if_previous_running=None, timeout=None), {},
        ]
        for settings in cases:
            with self.subTest(settings=settings):
                self.schedule.update(settings=settings)
                try:
                    SettingsConfig.load(config=dict(settings))
                    problem = None
                except (TypeError, ValueError) as error:
                    problem = str(error)
                answer = self.health('--json')
                health = json.loads(answer.stdout)
                if problem is None:
                    self.assertEqual((answer.returncode, health['state']), (0, 'healthy'))
                    continue
                self.assertEqual((answer.returncode, health['state']), (3, 'degraded'))
                reason = health['reasons'][0]
                self.assertIn(f'Trigger hourly (id {self.schedule.id})', reason)
                if 'unexpected keyword' in problem:
                    self.assertIn("unknown setting 'earth'", reason)
                else:
                    self.assertIn(problem, reason)
                text = self.health('--once').stdout
                self.assertIn(reason, text)
                self.assertIn(f'Fix the settings of trigger hourly (id {self.schedule.id}) on '
                              'its page in the editor', text)

    def test_a_paused_trigger_with_bad_settings_and_no_runs(self):
        # Paused, it schedules nothing: not a reason. Active, it may be why there are no runs.
        self.schedule.update(settings=dict(timeout='10m'), status='inactive')
        self.assertEqual(json.loads(self.health('--json').stdout)['state'], 'no_runs')
        self.schedule.update(status='active')
        answer = self.health('--json')
        health = json.loads(answer.stdout)
        self.assertEqual((answer.returncode, health['state']), (3, 'degraded'))
        self.assertIn('no runs in the last 30 days', health['reasons'][0])
        self.assertIn("timeout setting must be a whole number of seconds, not '10m'",
                      health['reasons'][1])
        # From triggers.yaml, it is fixed there.
        with open(os.path.join(self.repo_path, 'pipelines', self.pipeline.uuid, 'triggers.yaml'),
                  'w', encoding='utf-8') as file:
            file.write('triggers:\n- name: hourly\n  schedule_type: time\n'
                       '  schedule_interval: "@hourly"\n  settings:\n    timeout: 10m\n')
        self.assertIn(f'Fix the settings of trigger hourly (id {self.schedule.id}) in '
                      f'{self.repo_path}/pipelines/{self.pipeline.uuid}/triggers.yaml',
                      self.health('--once').stdout)

    def test_healthy_and_never_run(self):
        self.assertEqual(json.loads(self.health('--json').stdout)['state'], 'no_runs')
        self.run_of('completed', 0.2)
        answer = self.health('--json')
        self.assertEqual((answer.returncode, json.loads(answer.stdout)['state']),
                         (0, 'healthy'))
        missing = subprocess.run(
            [self.binary, 'health', self.repo_path, 'no_such_pipeline'],
            capture_output=True, text=True, env=self.env(), cwd='/')
        self.assertEqual(missing.returncode, 4)

    @unittest.skipIf(sys.platform == 'win32', 'pseudo-terminals')
    def test_the_dashboard_runs_in_a_terminal_and_restores_it(self):
        import fcntl
        import pty
        import struct
        import termios

        self.run_of('completed', 0.2)
        pid, fd = pty.fork()
        if pid == 0:
            os.execve(self.binary, [self.binary, 'health', self.repo_path,
                                    self.pipeline.uuid], self.env())
        fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack('HHHH', 32, 110, 0, 0))
        output = b''
        deadline = time.time() + 20
        while time.time() < deadline and b'HEALTHY' not in output:
            ready, _, _ = select.select([fd], [], [], 0.5)
            if ready:
                try:
                    output += os.read(fd, 65536)
                except OSError:
                    break
        os.write(fd, b'q')
        while True:
            try:
                ready, _, _ = select.select([fd], [], [], 5)
                if not ready:
                    break
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                output += chunk
            except OSError:
                break
        _, status = os.waitpid(pid, 0)
        os.close(fd)
        self.assertIn(b'HEALTHY', output)
        self.assertIn(self.pipeline.uuid.encode(), output)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        # The alternate screen was left: the terminal is as it was.
        self.assertIn(b'\x1b[?1049l', output)


class PythonFallbackTest(unittest.TestCase):
    def test_without_the_rust_cli_it_says_what_to_install(self):
        answer = CliRunner().invoke(app, ['health', '.', 'x'])
        self.assertEqual(answer.exit_code, 1)
        self.assertIn('mageml-cli', answer.output)
