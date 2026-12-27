"""
`mage triggers` (mage_ai/cli/triggers.py, CLI3): list and show read a project's triggers
with their next and last runs; on and off change them as the API does (a trigger in
triggers.yaml changes there too); run starts a run as Run now does; names shared by two
pipelines, unknown triggers and bad options say what to do.
"""
import json
import os
import shutil
from datetime import datetime, timedelta, timezone

import yaml
from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class TriggersCliTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.runner = CliRunner()
        # Rows of other tests stay in the test database: pipelines of this test's own.
        suffix = abs(hash(self._testMethodName)) % 10 ** 8
        self.sales = create_pipeline_with_blocks(f'cli_sales_{suffix}', self.repo_path)
        self.orders = create_pipeline_with_blocks(f'cli_orders_{suffix}', self.repo_path)
        for pipeline in (self.sales, self.orders):
            self.addCleanup(shutil.rmtree, os.path.join(self.repo_path, 'pipelines',
                                                        pipeline.uuid), True)
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.nightly = PipelineSchedule.create(
            name='nightly', pipeline_uuid=self.sales.uuid, schedule_type='time',
            schedule_interval='@daily', start_time=start, status='active',
            repo_path=self.repo_path)
        self.hook = PipelineSchedule.create(
            name='hook', pipeline_uuid=self.sales.uuid, schedule_type='api',
            status='inactive', repo_path=self.repo_path)
        # The same name in another pipeline.
        self.other = PipelineSchedule.create(
            name='hook', pipeline_uuid=self.orders.uuid, schedule_type='api',
            status='inactive', repo_path=self.repo_path)
        self.run = PipelineRun.create(
            pipeline_schedule_id=self.nightly.id, pipeline_uuid=self.sales.uuid,
            execution_date=start, status='completed')
        # nightly is in code too.
        path = os.path.join(self.repo_path, 'pipelines', self.sales.uuid, 'triggers.yaml')
        with open(path, 'w', encoding='utf-8') as file:
            yaml.safe_dump(dict(triggers=[dict(
                name='nightly', schedule_type='time', schedule_interval='@daily',
                start_time='2026-01-01 00:00:00', status='active')]), file)

    def cli(self, *args):
        return self.runner.invoke(app, ['triggers', *args], catch_exceptions=False)

    def rows(self, *args):
        answer = self.cli('list', self.repo_path, '--json', *args)
        self.assertEqual(answer.exit_code, 0, answer.output)
        return json.loads(answer.output)['triggers']

    def test_list_names_each_trigger_with_its_runs(self):
        rows = {(r['pipeline'], r['name']): r for r in self.rows()
                if r['pipeline'] in (self.sales.uuid, self.orders.uuid)}
        nightly = rows[(self.sales.uuid, 'nightly')]
        self.assertEqual((nightly['type'], nightly['schedule'], nightly['status']),
                         ('time', '@daily', 'active'))
        self.assertTrue(nightly['in_code'])
        self.assertEqual(nightly['last_run']['id'], self.run.id)
        self.assertEqual(nightly['last_run']['status'], 'completed')
        # The next midnight in UTC.
        next_run = datetime.strptime(nightly['next_run'], '%Y-%m-%dT%H:%M:%SZ')
        self.assertEqual((next_run.hour, next_run.minute), (0, 0))
        self.assertGreater(next_run.replace(tzinfo=timezone.utc), datetime.now(timezone.utc))
        hook = rows[(self.sales.uuid, 'hook')]
        self.assertEqual((hook['next_run'], hook['last_run'], hook['in_code']),
                         (None, None, False))

        mine = (self.sales.uuid, self.orders.uuid)
        self.assertEqual({r['name'] for r in self.rows('--status', 'active')
                          if r['pipeline'] in mine}, {'nightly'})
        self.assertEqual({r['pipeline'] for r in self.rows('--pipeline', self.orders.uuid)},
                         {self.orders.uuid})
        self.assertEqual({r['name'] for r in self.rows('--type', 'api')
                          if r['pipeline'] in mine}, {'hook'})
        text = self.cli('list', self.repo_path).output
        self.assertTrue(text.startswith('ID  '))
        self.assertIn(f'completed (run {self.run.id})', text)

    def test_show(self):
        answer = self.cli('show', self.repo_path, 'nightly', '--pipeline', self.sales.uuid)
        self.assertEqual(answer.exit_code, 0, answer.output)
        self.assertIn('Defined in:  triggers.yaml and the database', answer.output)
        self.assertIn(f'Last run:    completed (run {self.run.id}', answer.output)
        by_id = json.loads(self.cli('show', self.repo_path, str(self.hook.id), '--json').output)
        self.assertEqual((by_id['name'], by_id['pipeline']), ('hook', self.sales.uuid))

    def test_names_that_are_shared_unknown_or_wrong_say_what_to_do(self):
        shared = self.cli('show', self.repo_path, 'hook')
        # (Other tests' hooks may share the name too; the answer is the same.)
        self.assertEqual(shared.exit_code, 2)
        self.assertIn('give --pipeline or the id', shared.output)
        self.assertEqual(self.cli('show', self.repo_path, 'hook', '--pipeline',
                                  self.orders.uuid).exit_code, 0)
        missing = self.cli('show', self.repo_path, 'nosuch')
        self.assertEqual(missing.exit_code, 4)
        self.assertIn('mage triggers list shows them', missing.output)
        self.assertEqual(self.cli('list', self.repo_path, '--status', 'paused').exit_code, 2)
        self.assertEqual(self.cli('list', '/nonexistent/project').exit_code, 4)

    def test_off_and_on_change_the_database_and_triggers_yaml(self):
        answer = self.cli('off', self.repo_path, str(self.nightly.id))
        self.assertEqual(answer.exit_code, 0, answer.output)
        self.assertIn('active -> inactive', answer.output)
        self.assertEqual(PipelineSchedule.get(self.nightly.id).status.value, 'inactive')
        path = os.path.join(self.repo_path, 'pipelines', self.sales.uuid, 'triggers.yaml')
        with open(path, encoding='utf-8') as file:
            in_code = yaml.safe_load(file)['triggers'][0]
        self.assertEqual(in_code['status'], 'inactive')
        self.assertIn('already inactive',
                      self.cli('off', self.repo_path, str(self.nightly.id)).output)

        before = datetime.now(timezone.utc) - timedelta(seconds=5)
        self.assertEqual(self.cli('on', self.repo_path, str(self.nightly.id)).exit_code, 0)
        schedule = PipelineSchedule.get(self.nightly.id)
        self.assertEqual(schedule.status.value, 'active')
        enabled = schedule.last_enabled_at
        if enabled.tzinfo is None:
            enabled = enabled.replace(tzinfo=timezone.utc)
        self.assertGreater(enabled, before)

    def test_on_changes_one_line_of_a_file_a_person_wrote(self):
        """It wrote the whole file again, without its comments, and added the trigger's token,
        a secret, for the next git add to take (F-38)."""
        path = os.path.join(self.repo_path, 'pipelines', self.sales.uuid, 'triggers.yaml')
        with open(path, encoding='utf-8') as file:
            kept = file.read()
        self.addCleanup(lambda: open(path, 'w', encoding='utf-8').write(kept))
        name = self.nightly.name
        self.nightly.update(description=None, settings={}, variables={}, sla=None,
                            start_time=None)
        text = f"""# Runs after the sales arrive.
triggers:
- name: {name}   # the only one
  status: inactive
  schedule_type: {self.nightly.schedule_type.value}
  schedule_interval: '{self.nightly.schedule_interval}'
"""
        with open(path, 'w', encoding='utf-8') as file:
            file.write(text)
        self.nightly.update(status='inactive')
        answer = self.cli('on', self.repo_path, str(self.nightly.id))
        self.assertEqual(answer.exit_code, 0, answer.output)
        with open(path, encoding='utf-8') as file:
            result = file.read()
        self.assertEqual(result, text.replace('inactive', 'active'))

    def test_a_token_a_file_has_follows_the_database(self):
        from mage_ai.data_preparation.models import triggers

        def trigger(**values):
            return triggers.Trigger(name='t', pipeline_uuid=self.other.pipeline_uuid,
                                    schedule_type='api', status='active', **values)

        path = triggers.get_triggers_file_path(self.other.pipeline_uuid)
        self.assertFalse(os.path.exists(path))
        self.addCleanup(lambda: os.path.exists(path) and os.remove(path))
        triggers.add_or_update_trigger_for_pipeline_and_persist(
            trigger(token='secret'), self.other.pipeline_uuid)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(
                file.read(), 'triggers:\n- name: t\n  schedule_type: api\n  status: active\n')
        with open(path, 'a', encoding='utf-8') as file:
            file.write('  token: before\n')
        for token, line in (('rotated', '  token: rotated\n'), (None, '')):
            triggers.add_or_update_trigger_for_pipeline_and_persist(
                trigger(token=token), self.other.pipeline_uuid)
            with open(path, encoding='utf-8') as file:
                self.assertTrue(file.read().endswith('status: active\n' + line))

    def test_several_at_once_ask_first(self):
        keys = [str(self.hook.id), str(self.other.id)]
        declined = self.runner.invoke(app, ['triggers', 'on', self.repo_path, *keys],
                                      input='n\n')
        self.assertEqual(declined.exit_code, 1)
        self.assertEqual(PipelineSchedule.get(self.hook.id).status.value, 'inactive')
        self.assertEqual(self.cli('on', self.repo_path, *keys, '--yes').exit_code, 0)
        for key in (self.hook.id, self.other.id):
            self.assertEqual(PipelineSchedule.get(key).status.value, 'active')

    def test_run_creates_a_run_as_run_now_does(self):
        answer = self.cli('run', self.repo_path, str(self.nightly.id), '--var', 'region=north')
        self.assertEqual(answer.exit_code, 0, answer.output)
        run = (PipelineRun.query.filter(PipelineRun.pipeline_schedule_id == self.nightly.id)
               .order_by(PipelineRun.id.desc()).first())
        self.assertNotEqual(run.id, self.run.id)
        self.assertEqual(run.variables.get('region'), 'north')
        self.assertIn(f'Run {run.id} of {self.sales.uuid} created', answer.output)
        bad = self.cli('run', self.repo_path, str(self.nightly.id), '--var', 'novalue')
        self.assertEqual(bad.exit_code, 2)

    def test_the_pipeline_exists(self):
        self.assertIsNotNone(Pipeline.get(self.sales.uuid, repo_path=self.repo_path))

    def created(self, name):
        return PipelineSchedule.repo_query.filter(
            PipelineSchedule.pipeline_uuid == self.orders.uuid,
            PipelineSchedule.name == name,
        ).first()

    def test_create_from_options_is_inactive_and_checked_first(self):
        answer = self.cli('create', self.repo_path, self.orders.uuid, '--name', 'morning',
                          '--schedule', '0 6 * * *', '--start', '2026-12-09 06:00',
                          '--var', 'region=north', '--description', 'the morning load')
        self.assertEqual(answer.exit_code, 0, answer.output)
        schedule = self.created('morning')
        self.assertIn(f'Created trigger {self.orders.uuid}/morning (id {schedule.id}, time, '
                      '0 6 * * *, inactive)', answer.output)
        self.assertIn(f'mage triggers on <project> {schedule.id} starts it', answer.output)
        self.assertEqual(schedule.status.value, 'inactive')
        self.assertEqual(schedule.variables, dict(region='north'))
        self.assertEqual(schedule.description, 'the morning load')
        start = schedule.start_time.replace(tzinfo=schedule.start_time.tzinfo or timezone.utc)
        self.assertEqual(start, datetime(2026, 12, 9, 6, tzinfo=timezone.utc))

        api = self.cli('create', self.repo_path, self.orders.uuid, '--name', 'webhook',
                       '--type', 'api', '--status', 'active')
        self.assertEqual(api.exit_code, 0, api.output)
        self.assertEqual(self.created('webhook').status.value, 'active')
        self.assertIsNone(self.created('webhook').schedule_interval)

        for args, expected in [
            (['--name', 'morning', '--schedule', '@daily'], 'has a trigger morning'),
            (['--name', 'bad', '--schedule', '61 * * * *'], 'Cron expression is invalid'),
            (['--name', 'bare'], 'needs --schedule'),
            (['--name', 'hooked', '--type', 'api', '--schedule', '@daily'],
             'runs without a schedule'),
            (['--name', 'later', '--schedule', '@daily', '--start', 'tomorrow'],
             'is not a time'),
            (['--schedule', '@daily'], '--name is required'),
        ]:
            with self.subTest(args):
                refused = self.cli('create', self.repo_path, self.orders.uuid, *args)
                self.assertEqual(refused.exit_code, 2, refused.output)
                self.assertIn(expected, refused.output)
        self.assertIsNone(self.created('bad'))
        missing = self.cli('create', self.repo_path, 'cli_nosuch', '--name', 'x',
                           '--schedule', '@daily')
        self.assertEqual(missing.exit_code, 4, missing.output)
        self.assertIn('No pipeline cli_nosuch', missing.output)

    def test_create_from_a_triggers_file(self):
        path = os.path.join(self.repo_path, 'cli_triggers.yaml')
        self.addCleanup(os.remove, path)
        with open(path, 'w', encoding='utf-8') as file:
            yaml.safe_dump(dict(triggers=[
                dict(name='from_file', schedule_type='time', schedule_interval='@hourly',
                     start_time='2026-12-09 00:00:00', status='inactive',
                     variables=dict(limit=5)),
                dict(name='from_file_api', schedule_type='api'),
            ]), file)
        answer = self.cli('create', self.repo_path, self.orders.uuid, '--file', path)
        self.assertEqual(answer.exit_code, 0, answer.output)
        self.assertEqual(answer.output.count('Created trigger'), 2)
        self.assertEqual(self.created('from_file').variables, dict(limit=5))
        self.assertEqual(self.created('from_file_api').schedule_type.value, 'api')

        # One name taken: none of the file's triggers is created.
        with open(path, 'w', encoding='utf-8') as file:
            yaml.safe_dump(dict(triggers=[dict(name='fresh', schedule_type='api'),
                                          dict(name='from_file', schedule_type='api')]), file)
        taken = self.cli('create', self.repo_path, self.orders.uuid, '--file', path)
        self.assertEqual(taken.exit_code, 2, taken.output)
        self.assertIn('none was created', taken.output)
        self.assertIsNone(self.created('fresh'))

        with open(path, 'w', encoding='utf-8') as file:
            yaml.safe_dump(dict(triggers=[dict(name='broken', schedule_type='time',
                                               schedule_interval='every day')]), file)
        refused = self.cli('create', self.repo_path, self.orders.uuid, '--file', path)
        self.assertEqual(refused.exit_code, 2, refused.output)
        self.assertIsNone(self.created('broken'))

    def test_edit_prints_each_change(self):
        answer = self.cli('edit', self.repo_path, str(self.nightly.id), '--schedule', '@hourly',
                          '--landing-time', '--var', 'region=south', '--name', 'hourly')
        self.assertEqual(answer.exit_code, 0, answer.output)
        schedule = PipelineSchedule.get(self.nightly.id)
        self.assertEqual(schedule.name, 'hourly')
        self.assertEqual(schedule.schedule_interval, '@hourly')
        self.assertTrue(schedule.landing_time_enabled())
        self.assertIn('schedule: @daily -> @hourly', answer.output)
        self.assertIn('landing time: False -> True', answer.output)
        self.assertIn('variables:  -> {"region": "south"}', answer.output)

        nothing = self.cli('edit', self.repo_path, str(self.nightly.id))
        self.assertEqual(nothing.exit_code, 2)
        self.assertIn('Nothing to change', nothing.output)
        api = self.cli('edit', self.repo_path, str(self.hook.id), '--schedule', '@daily')
        self.assertEqual(api.exit_code, 2)
        self.assertIn('it has no schedule', api.output)
        bad = self.cli('edit', self.repo_path, str(self.nightly.id), '--schedule', 'often')
        self.assertEqual(bad.exit_code, 2)
        self.assertEqual(PipelineSchedule.get(self.nightly.id).schedule_interval, '@hourly')
