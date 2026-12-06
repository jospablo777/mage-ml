"""
A full disk (I-938, found on a 300 MB disk image filled to the end): saves answered 500 with
the server's traceback as their message, a run that could not create its log folder failed
without a reason anywhere but the server log, and nothing warned before it happened. Files
stayed whole: saves write a new file and rename it.
"""
import asyncio
import errno
import os
from collections import namedtuple
from datetime import datetime
from unittest.mock import patch

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler, schedule_all
from mage_ai.server import health
from mage_ai.shared.io import safe_write
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user


def full(*args, **kwargs):
    raise OSError(errno.ENOSPC, 'No space left on device', '/project/metadata.yaml')


class FullDiskTest(DBTestCase):
    def test_a_save_on_a_full_disk_answers_507_and_changes_nothing(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        before = open(pipeline.config_path, encoding='utf-8').read()
        Role.create_default_roles()
        editor = create_user(roles_new=[Role.get_role('Editor')])
        with patch('mage_ai.data_preparation.models.pipeline.safe_write_async',
                   side_effect=full), \
                patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            response = asyncio.run(BaseOperation(
                user=editor, action=OperationType.UPDATE, resource='pipelines',
                pk=pipeline.uuid, payload=dict(pipeline=dict(description='changed')),
            ).execute())
        error = response['error']
        self.assertEqual(error['code'], 507, error)
        self.assertIn('The disk is full', error['message'])
        self.assertNotIn('Traceback', error['message'])
        self.assertEqual(open(pipeline.config_path, encoding='utf-8').read(), before)
        # The check of the YAML is in memory now: no metadata.yaml.test written beside it.
        self.assertFalse(os.path.exists(f'{pipeline.config_path}.test'))

    def test_a_failed_safe_write_leaves_the_file_and_no_temporary(self):
        path = os.path.join(self.repo_path, 'full_disk_probe.yaml')
        safe_write(path, 'a: 1\n')
        self.addCleanup(os.remove, path)

        def write_some(file, content):
            file.write(content[:2])
            full()

        with self.assertRaises(OSError):
            safe_write(path, 'a: 2\n', write_func=write_some)
        self.assertEqual(open(path, encoding='utf-8').read(), 'a: 1\n')
        self.assertEqual([n for n in os.listdir(self.repo_path) if n.endswith('.writing')], [])

        def disk_full_on_the_temporary(file, content):
            raise OSError(errno.ENOSPC, 'No space left on device', file.name)

        # The error names the file being saved, not the temporary file beside it.
        with self.assertRaises(OSError) as raised:
            safe_write(path, 'a: 3\n', write_func=disk_full_on_the_temporary)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        self.assertEqual(os.path.realpath(raised.exception.filename), os.path.realpath(path))

    def test_a_run_that_cannot_start_says_why(self):
        pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='hourly', pipeline_uuid=pipeline.uuid, schedule_interval='@hourly',
            schedule_type='time', status='active', start_time=datetime(2026, 1, 1),
        )
        with patch.object(PipelineScheduler, 'start', side_effect=full):
            schedule_all()
        (run,) = PipelineRun.query.filter(PipelineRun.pipeline_schedule_id == schedule.id).all()
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.FAILED)
        message = run.metrics['error']['message']
        self.assertIn('did not start', message)
        self.assertIn('No space left on device', message)
        # The run page reads it from the detail's basic format.
        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            response = asyncio.run(BaseOperation(
                user=viewer, action=OperationType.DETAIL, resource='pipeline_runs', pk=run.id,
                meta=dict(_format='with_basic_details'),
            ).execute())
        self.assertIn('pipeline_run', response, response)
        self.assertEqual(response['pipeline_run']['error'], message)


Usage = namedtuple('Usage', 'total used free percent')


class LowDiskTest(DBTestCase):
    def test_low_disk_is_flagged_under_1_gib_or_5_percent(self):
        gib = 1024 ** 3
        for total, free, low in ((100 * gib, 50 * gib, False), (100 * gib, 4 * gib, True),
                                 (500 * gib, 0.9 * gib, True), (10 * gib, 2 * gib, False)):
            with self.subTest(total=total, free=free), patch.object(
                health.psutil, 'disk_usage',
                return_value=Usage(total, total - free, free, 0),
            ):
                self.assertEqual(health.disk_status(self.repo_path)['low'], low)
        self.assertIsNone(health.disk_status(os.path.join(self.repo_path, 'missing')))

    def test_the_report_measures_the_disk_now(self):
        with patch.object(health, 'start'), patch.object(
            health.psutil, 'disk_usage', return_value=Usage(100, 99, 1, 99),
        ), patch.object(health, 'storage_paths',
                        return_value=dict(variables=self.repo_path, database=None)):
            storage = health.report()['storage']
        self.assertTrue(storage['disk']['low'])
        self.assertEqual(storage['disk']['free_bytes'], 1)
