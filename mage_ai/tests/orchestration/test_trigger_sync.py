"""
triggers.yaml to the database (sync_schedules), as the scheduler runs it on every pass.
"""
import logging
import os
import stat
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import (
    ScheduleStatus,
    get_triggers_file_path,
    load_trigger_configs,
    triggers_cache,
)
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.orchestration.pipeline_scheduler_original import sync_schedules
from mage_ai.tests.base_test import DBTestCase

HOURLY = "  schedule_type: time\n  schedule_interval: '0 * * * *'\n  status: active\n"


class TriggerSyncTest(DBTestCase):
    def setUp(self):
        super().setUp()
        triggers_cache.clear()
        self.addCleanup(triggers_cache.clear)

    def pipeline(self, suffix=''):
        pipeline = Pipeline.create(f'{self._testMethodName[:40]}{suffix}',
                                   repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        return pipeline

    def write(self, pipeline, text, age=10):
        """The file as an earlier edit left it: old enough for the cache to trust."""
        path = get_triggers_file_path(pipeline.uuid)
        with open(path, 'w') as f:
            f.write(text)
        past = time.time() - age
        os.utime(path, (past, past))
        return path

    def schedules(self, pipeline):
        return PipelineSchedule.query.filter_by(pipeline_uuid=pipeline.uuid).all()

    def sync(self, *pipelines):
        with self.assertLogs(level='DEBUG') as logs:
            sync_schedules([p.uuid for p in pipelines])
            logging.getLogger(__name__).info('synced')  # a sync may log nothing
        return '\n'.join(logs.output)

    def test_a_bad_trigger_in_one_file_does_not_stop_another_files(self):
        """L-249: one batch for every file; a value the database refused failed it, and no
        trigger change of any pipeline reached the database while it stayed."""
        bad, good = self.pipeline('_a'), self.pipeline('_b')
        self.write(bad, f"triggers:\n- name: cron\n{HOURLY.replace('0 * * * *', '61 * * * *')}"
                        f"- name: sla\n{HOURLY}  sla: 10m\n"
                        f"- name: setting\n{HOURLY}  settings:\n    timout: 60\n"
                        f"- name: variables\n{HOURLY}  variables: [1, 2]\n")
        self.write(good, f'triggers:\n- name: t\n{HOURLY}  sla: "600"\n'
                         f"  start_time: '2030-01-01 06:00:00'\n"
                         f'- name: day\n{HOURLY}  start_time: 2030-01-02\n')

        logged = self.sync(bad, good)

        self.assertEqual(
            sorted((s.name, s.sla, s.start_time.replace(tzinfo=None))
                   for s in self.schedules(good)),
            [('day', None, datetime(2030, 1, 2)), ('t', 600, datetime(2030, 1, 1, 6))])
        self.assertEqual(self.schedules(bad), [])
        for name, words in (('cron', "'61 * * * *' is not a cron expression"),
                            ('sla', "sla '10m' must be a number of seconds"),
                            ('setting', "unexpected keyword argument 'timout'"),
                            ('variables', 'variables must be a mapping')):
            self.assertIn(f"Trigger {name!r} of pipeline {bad.uuid!r}", logged)
            self.assertIn(words, logged)

    def test_the_editor_refuses_a_file_the_scheduler_would_refuse(self):
        from mage_ai.data_preparation.models.triggers import TriggerError

        content = f"triggers:\n- name: t\n{HOURLY}  sla: 10m\n"
        with self.assertRaises(Exception) as caught:
            load_trigger_configs(content, pipeline_uuid='p', raise_exception=True)
        self.assertIsInstance(caught.exception.__cause__, TriggerError)
        self.assertEqual(
            [t.status for t in load_trigger_configs(f'triggers:\n- name: t\n{HOURLY}',
                                                    pipeline_uuid='p', raise_exception=True)],
            [ScheduleStatus.ACTIVE])

    def test_a_sync_that_failed_is_tried_again(self):
        """L-250: the cache took the file as synced when it was read, before the database
        write: after one failed write (the database away for a moment) the trigger never
        reached the database until the file changed or the scheduler restarted."""
        pipeline = self.pipeline()
        self.write(pipeline, f'triggers:\n- name: t\n{HOURLY}')
        with patch.object(PipelineSchedule, 'create_or_update_batch',
                          side_effect=RuntimeError('the database went away')):
            with self.assertRaises(RuntimeError):
                sync_schedules([pipeline.uuid])

        sync_schedules([pipeline.uuid])

        self.assertEqual([s.name for s in self.schedules(pipeline)], ['t'])

    def test_a_file_the_scheduler_cannot_write_still_syncs(self):
        """L-251: the sync wrote last_enabled_at back into triggers.yaml. A file it could not
        write (git-sync, a ConfigMap, an image) failed the batch: no trigger of any pipeline
        reached the database. And each start gave a new last_enabled_at, so a run due
        before the start was skipped as an initial run."""
        pipeline = self.pipeline()
        path = self.write(pipeline, f'triggers:\n- name: t\n{HOURLY}')
        folder = os.path.dirname(path)
        os.chmod(path, stat.S_IRUSR)
        os.chmod(folder, stat.S_IRUSR | stat.S_IXUSR)
        self.addCleanup(os.chmod, folder, 0o755)
        self.addCleanup(os.chmod, path, 0o644)

        self.sync(pipeline)
        [schedule] = self.schedules(pipeline)
        self.assertEqual(schedule.status, ScheduleStatus.ACTIVE)
        self.assertIsNotNone(schedule.last_enabled_at)

        enabled = schedule.last_enabled_at
        triggers_cache.clear()  # a restart
        self.sync(pipeline)
        [schedule] = self.schedules(pipeline)
        schedule.refresh()
        self.assertEqual(schedule.last_enabled_at, enabled)

    def test_a_trigger_that_cannot_be_read_is_paused_and_named(self):
        """L-258: an entry that could not be read was skipped with a traceback on stdout,
        and the database kept the trigger as it last was: one turned off with a typo
        (status: disabled) kept running."""
        pipeline = self.pipeline()
        self.write(pipeline, f'triggers:\n- name: typo\n{HOURLY}- name: cron\n{HOURLY}',
                   age=20)
        self.sync(pipeline)
        self.write(pipeline,
                   f"triggers:\n- name: typo\n{HOURLY.replace('active', 'disabled')}"
                   f"- name: cron\n{HOURLY.replace('0 * * * *', '0 25 * * *')}", age=10)

        logged = self.sync(pipeline)

        self.assertEqual(sorted((s.name, s.status) for s in self.schedules(pipeline)),
                         [('cron', ScheduleStatus.INACTIVE), ('typo', ScheduleStatus.INACTIVE)])
        self.assertIn(f"Trigger 'typo' of pipeline {pipeline.uuid!r} cannot be read", logged)
        self.assertIn("'disabled' is not a valid ScheduleStatus. It is not synced", logged)
        self.assertIn("schedule_interval '0 25 * * *' is not a cron expression", logged)
        self.assertEqual(logged.count('The trigger is paused until its entry is fixed.'), 2)

        self.write(pipeline, f'triggers:\n- name: typo\n{HOURLY}- name: cron\n{HOURLY}',
                   age=5)
        self.sync(pipeline)
        self.assertEqual({s.status for s in self.schedules(pipeline)}, {ScheduleStatus.ACTIVE})

    def test_two_entries_of_one_name_are_refused(self):
        """L-252: two entries named t each became a trigger, both active, and later syncs
        updated only one. Entries of one name for different envs are kept."""
        pipeline = self.pipeline()
        self.write(pipeline, f'triggers:\n- name: t\n{HOURLY}', age=20)
        self.sync(pipeline)
        self.write(pipeline, f"triggers:\n- name: t\n{HOURLY}"
                             f"- name: t\n{HOURLY.replace('0 * * * *', '30 * * * *')}"
                             f"- name: e\n{HOURLY}  envs: [prod]\n"
                             f"- name: e\n{HOURLY}  envs: [dev]\n", age=10)

        logged = self.sync(pipeline)

        self.assertEqual(sorted((s.name, s.status) for s in self.schedules(pipeline)),
                         [('t', ScheduleStatus.INACTIVE)])
        self.assertIn(f"Trigger 't' of pipeline {pipeline.uuid!r} is defined 2 times", logged)
        self.assertNotIn("Trigger 'e'", logged)

        with self.assertRaises(Exception) as caught:
            load_trigger_configs(f"triggers:\n- name: t\n{HOURLY}- name: t\n{HOURLY}",
                                 pipeline_uuid='p', raise_exception=True)
        self.assertIn('defined twice for the same environment', str(caught.exception))

    def test_timeout_and_run_limit_settings_are_read_and_checked(self):
        """L-257, L-259: timeout and timeout_status were used as written: '10m' failed
        int() where the scheduler checks the timeout, swallowed, so the run never timed
        out; a timeout_status such as 'warning' (in the docs) is no run status."""
        from mage_ai.data_preparation.models.triggers import (
            SettingError,
            SettingsConfig,
        )

        read = SettingsConfig.load(config=dict(
            timeout='600', timeout_status=' Cancelled', pipeline_run_limit=2.0))
        self.assertEqual((read.timeout, read.timeout_status, read.pipeline_run_limit),
                         (600, 'cancelled', 2))
        cleared = SettingsConfig.load(config=dict(timeout='', timeout_status=''))
        self.assertEqual((cleared.timeout, cleared.timeout_status), (None, None))
        for settings, words in ((dict(timeout='10m'), "timeout setting must be a whole "
                                                      "number of seconds, not '10m'"),
                                (dict(timeout=-5), 'not -5'),
                                (dict(timeout=True), 'not True'),
                                (dict(timeout_status='warning'),
                                 "must be failed or cancelled, not 'warning'"),
                                (dict(pipeline_run_limit='two'), "not 'two'")):
            with self.assertRaises(SettingError) as caught:
                SettingsConfig.load(config=settings)
            self.assertIn(words, str(caught.exception))

        pipeline = self.pipeline()
        self.write(pipeline, f"triggers:\n- name: t\n{HOURLY}  settings:\n    timeout: 10m\n")
        logged = self.sync(pipeline)
        self.assertEqual(self.schedules(pipeline), [])
        self.assertIn("timeout setting must be a whole number of seconds, not '10m'", logged)

    def test_a_time_with_an_offset_keeps_its_instant(self):
        """L-253: SQLite and MySQL drop a time's UTC offset without converting it: a
        start_time of 08:00-06:00 was read as 08:00 UTC, six hours early."""
        from mage_ai.orchestration.db.models.schedules import PipelineRun
        from mage_ai.orchestration.pipeline_scheduler_original import (
            configure_pipeline_run_payload,
        )

        pipeline = self.pipeline()
        self.write(pipeline, f'triggers:\n- name: t\n{HOURLY}'
                             f'  start_time: 2030-01-01T08:00:00-06:00\n')
        self.sync(pipeline)
        [schedule] = self.schedules(pipeline)
        schedule.refresh()
        self.assertEqual(schedule.start_time.replace(tzinfo=timezone.utc),
                         datetime(2030, 1, 1, 14, tzinfo=timezone.utc))

        chicago = timezone(timedelta(hours=-6))
        payload, _ = configure_pipeline_run_payload(
            schedule, pipeline.type,
            dict(execution_date='2030-01-01T00:00:00-06:00', variables={}),
            pipeline=pipeline)
        self.assertEqual(payload['execution_date'],
                         datetime(2030, 1, 1, 6, tzinfo=timezone.utc))
        run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid,
                                 execution_date=datetime(2030, 1, 1, 0, tzinfo=chicago))
        run.refresh()
        self.assertEqual(run.execution_date.replace(tzinfo=timezone.utc),
                         datetime(2030, 1, 1, 6, tzinfo=timezone.utc))

    def test_a_trigger_gone_from_the_file_is_paused(self):
        """L-255: the sync only created and updated: a trigger removed from triggers.yaml,
        renamed there, or left out of this instance by its envs stayed active and kept
        running. A trigger made in the UI only is not the file's to pause."""
        pipeline = self.pipeline()
        ui_only = PipelineSchedule.create(
            name='ui_only', pipeline_uuid=pipeline.uuid, schedule_type='time',
            schedule_interval='0 * * * *', status=ScheduleStatus.ACTIVE)
        self.write(pipeline, f'triggers:\n- name: kept\n{HOURLY}- name: removed\n{HOURLY}'
                             f'- name: old_name\n{HOURLY}- name: elsewhere\n{HOURLY}', age=20)
        self.sync(pipeline)
        self.write(pipeline, f'triggers:\n- name: kept\n{HOURLY}- name: new_name\n{HOURLY}'
                             f'- name: elsewhere\n{HOURLY}  envs: [prod]\n', age=10)

        logged = self.sync(pipeline)

        found = {s.name: (s.status, s.in_code) for s in self.schedules(pipeline)}
        self.assertEqual(found, {
            'kept': (ScheduleStatus.ACTIVE, True),
            'new_name': (ScheduleStatus.ACTIVE, True),
            'removed': (ScheduleStatus.INACTIVE, False),
            'old_name': (ScheduleStatus.INACTIVE, False),
            'elsewhere': (ScheduleStatus.INACTIVE, False),
            'ui_only': (ScheduleStatus.ACTIVE, None),
        })
        for name in ('removed', 'old_name', 'elsewhere'):
            self.assertIn(f'Trigger {name!r} of pipeline {pipeline.uuid!r} is no longer in '
                          'triggers.yaml for this instance: it is paused.', logged)
        self.assertNotIn("'ui_only'", logged)
        ui_only.refresh()

        # Back in the file: the file's trigger again, as the file says.
        self.write(pipeline, f'triggers:\n- name: kept\n{HOURLY}- name: removed\n{HOURLY}',
                   age=5)
        self.sync(pipeline)
        [removed] = [s for s in self.schedules(pipeline) if s.name == 'removed']
        removed.refresh()
        self.assertEqual((removed.status, removed.in_code), (ScheduleStatus.ACTIVE, True))

    def test_a_file_that_cannot_be_read_leaves_its_triggers_as_they_were(self):
        """A triggers.yaml that cannot be read at all (a merge marker, a bad indent) keeps
        the triggers last read, as the database has them: pausing them stopped every
        schedule of the pipeline for one bad character. The error is logged on each change,
        then again every UNREADABLE_FILE_LOG_SECONDS while it stays."""
        from mage_ai.orchestration import pipeline_scheduler_original as scheduler

        pipeline = self.pipeline()
        self.write(pipeline, f'triggers:\n- name: t\n{HOURLY}', age=30)
        self.sync(pipeline)
        self.write(pipeline, '<<<<<<< HEAD\ntriggers:\n- name: t\n  schedule_type: [time\n',
                   age=20)
        self.addCleanup(scheduler._UNREADABLE_FILES_LOGGED.clear)

        logged = self.sync(pipeline)
        again = self.sync(pipeline)
        with patch.object(scheduler, 'UNREADABLE_FILE_LOG_SECONDS', 0):
            later = self.sync(pipeline)

        [schedule] = self.schedules(pipeline)
        schedule.refresh()
        self.assertEqual((schedule.status, schedule.in_code), (ScheduleStatus.ACTIVE, True))
        self.assertIn(f'The triggers.yaml of pipeline {pipeline.uuid!r} cannot be read', logged)
        self.assertIn('Its triggers stay as they were last read', logged)
        self.assertNotIn('cannot be read', again)
        self.assertIn('cannot be read', later)
        self.assertNotIn('paused', logged + later)

        self.write(pipeline, f"triggers:\n- name: t\n{HOURLY.replace('active', 'inactive')}",
                   age=10)
        self.sync(pipeline)
        schedule.refresh()
        self.assertEqual(schedule.status, ScheduleStatus.INACTIVE)

    def test_triggers_not_read_from_a_file_are_never_paused(self):
        """L-255: only a trigger the sync read from triggers.yaml is paused when its entry
        goes. One made in the UI or the API, and one of a database upgraded from 0.9.5
        (in_code NULL), stay as they are with an empty file or none; an upgraded trigger
        that the file still lists is marked and stays active."""
        pipeline = self.pipeline()
        made_in_ui = PipelineSchedule.create(
            name='made_in_ui', pipeline_uuid=pipeline.uuid, schedule_type='time',
            schedule_interval='0 * * * *', status=ScheduleStatus.ACTIVE)
        upgraded = PipelineSchedule.create(
            name='upgraded', pipeline_uuid=pipeline.uuid, schedule_type='time',
            schedule_interval='0 * * * *', status=ScheduleStatus.ACTIVE)
        self.assertIsNone(upgraded.in_code)

        path = self.write(pipeline, 'triggers: []\n', age=30)
        self.sync(pipeline)
        os.remove(path)
        triggers_cache.clear()
        self.sync(pipeline)
        for schedule in (made_in_ui, upgraded):
            schedule.refresh()
            self.assertEqual((schedule.status, schedule.in_code),
                             (ScheduleStatus.ACTIVE, None), schedule.name)

        self.write(pipeline, f'triggers:\n- name: upgraded\n{HOURLY}', age=10)
        self.sync(pipeline)
        for schedule, in_code in ((made_in_ui, None), (upgraded, True)):
            schedule.refresh()
            self.assertEqual((schedule.status, schedule.in_code),
                             (ScheduleStatus.ACTIVE, in_code), schedule.name)

    def test_the_sync_leaves_the_file_as_a_person_wrote_it(self):
        """The sync wrote last_enabled_at into triggers.yaml by dumping it again: the comments
        and the order went, a token came (F-38), and two entries of one name became one
        (L-273)."""
        pipeline = self.pipeline()
        path = self.write(pipeline, f"# Ours.\ntriggers:\n- name: keep  # hourly\n{HOURLY}"
                                    f"- name: dup\n{HOURLY}"
                                    f"- name: dup\n{HOURLY.replace('0 * * * *', '30 * * * *')}")
        with open(path) as file:
            before = file.read()
        self.sync(pipeline)
        triggers_cache.clear()
        self.sync(pipeline)

        self.assertEqual(sorted(s.name for s in self.schedules(pipeline)), ['keep'])
        with open(path) as file:
            self.assertEqual(file.read(), before)

    def test_since_when_a_trigger_is_on(self):
        """The database keeps the time; one in the file counts when it is newer."""
        pipeline = self.pipeline()
        off = HOURLY.replace('active', 'inactive')

        def enabled(text):
            self.write(pipeline, f'triggers:\n- name: t\n{text}')
            triggers_cache.clear()
            self.sync(pipeline)
            [schedule] = self.schedules(pipeline)
            schedule.refresh()
            found = schedule.last_enabled_at
            return found if found is None or found.tzinfo else found.replace(tzinfo=timezone.utc)

        old = '  last_enabled_at: 2024-01-01 00:00:00\n'
        self.assertIsNone(enabled(off))
        start = datetime.now(timezone.utc)
        first = enabled(HOURLY)
        self.assertGreaterEqual(first, start)
        self.assertEqual(enabled(HOURLY + old), first)
        # Off and on again by hand, with the old time still there: on since now.
        enabled(off + old)
        self.assertGreater(enabled(HOURLY + old), first)
        later = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(hours=1)
        self.assertEqual(
            enabled(HOURLY + f'  last_enabled_at: {later:%Y-%m-%d %H:%M:%S}\n'), later)
