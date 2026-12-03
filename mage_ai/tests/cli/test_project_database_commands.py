"""
Commands that read a project's runs open that project's database, whatever the working
directory (I-775): `mage approve`, `mage openapi`, `mage partitions` and `mage
run-timeline` imported the database models before setting the project, which bound the
working directory's database: they failed with "no such table" or read another project.
Each command runs in its own process here, as a user runs it; in-process tests had the
test database bound already.
"""
import os
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

from mage_ai.tests.base_test import TestCase

MIGRATE = textwrap.dedent('''
    import logging
    import sys

    from mage_ai.settings.repo import set_repo_path

    set_repo_path(sys.argv[1])
    from mage_ai.orchestration.db.database_manager import database_manager

    database_manager.run_migrations(log_level=logging.ERROR)

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import (
        BlockRun,
        PipelineRun,
        PipelineSchedule,
    )

    db_connection.start_session()
    schedule = PipelineSchedule.create(name='calls', pipeline_uuid='orders',
                                       schedule_type='api', repo_path=sys.argv[1])
    run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid='orders',
                             create_block_runs=False)
    block_run = BlockRun.create(pipeline_run_id=run.id, block_uuid='load')
    PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid='orders',
                       create_block_runs=False, partition='2026-12-01', status='failed')
    print(schedule.id, run.id, block_run.id)
''')

CLI = textwrap.dedent('''
    import sys

    from typer.testing import CliRunner

    from mage_ai.cli.main import app

    result = CliRunner().invoke(app, sys.argv[1:])
    print(result.output)
    if result.exception and not isinstance(result.exception, SystemExit):
        print(repr(result.exception))
    sys.exit(result.exit_code)
''')


class ProjectDatabaseCommandsTest(TestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(tempfile.mkdtemp())
        self.project = self.root / 'demo_project'
        self.project.mkdir()
        # As mage init writes it: the database under ~/.mage_data/<project>.
        (self.project / 'metadata.yaml').write_text(
            'project_type: standalone\nvariables_dir: ~/.mage_data\n')
        pipeline = self.project / 'pipelines' / 'orders'
        pipeline.mkdir(parents=True)
        (pipeline / 'metadata.yaml').write_text(
            'name: orders\nuuid: orders\ntype: python\n'
            'partitions:\n  key: day\n  daily:\n    start: 2026-12-01\n    end: 2026-12-02\n')
        self.elsewhere = self.root / 'elsewhere'
        self.elsewhere.mkdir()
        self.env = {
            key: value for key, value in os.environ.items()
            if not key.startswith('MAGE_DATABASE')
            # ENV=test_mage would point every process at the test database.
            and key not in ('DB_CONNECTION_URL', 'ENV', 'MAGE_DATA_DIR', 'MAGE_REPO_PATH')
        }
        self.env.update(HOME=str(self.root), PYTHONPATH=os.getcwd())
        seeded = self.python(MIGRATE, str(self.project), check=True)
        self.schedule_id, self.run_id, self.block_run_id = seeded.stdout.split()[-3:]

    def tearDown(self):
        import shutil

        shutil.rmtree(self.root, ignore_errors=True)
        super().tearDown()

    def python(self, code, *args, check=False):
        return subprocess.run(
            [sys.executable, '-c', code, *args], capture_output=True, text=True,
            cwd=self.elsewhere, env=self.env, timeout=300, check=check,
        )

    def test_each_command_opens_the_project_database(self):
        # Each finds what is only in the project's database.
        for args, exit_code, expected in (
            (['approvals', str(self.project)], 0, 'No block run waits for an approval.'),
            (['approve', str(self.project), self.block_run_id], 1,
             f'Block run {self.block_run_id} does not wait for an approval.'),
            (['run-timeline', str(self.project), self.run_id], 0,
             f'Run {self.run_id} of orders:'),
            (['openapi', str(self.project), 'orders'], 0,
             f'/api/pipeline_schedules/{self.schedule_id}/api_trigger'),
            (['partitions', str(self.project), 'orders', '--state', 'failed'], 0,
             '2026-12-01'),
        ):
            with self.subTest(command=args[0]):
                result = self.python(CLI, *args)
                output = ' '.join((result.stdout + result.stderr).split())
                self.assertNotIn('no such table', output)
                self.assertIn(expected, output)
                self.assertEqual(result.returncode, exit_code, output)
