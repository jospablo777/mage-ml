"""
Scheduled reports (mage_ai/apps/reports.py): a notebook or Quarto document rendered to HTML
in its own process, on a cron schedule, after a pipeline's completed run, or on request;
renders kept with their history and pruned, failures kept with their error, the link
emailed to the recipients, and a registered dataset read from inside a report.
"""
import json
import os
import shutil
import tempfile
import textwrap
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import nbformat
import yaml

from mage_ai.apps import DatasetNotReady, dataset, environment, reports
from mage_ai.apps.reports import ReportError
from mage_ai.data_preparation import datasets
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase


def notebook(*cells: str) -> str:
    book = nbformat.v4.new_notebook()
    book.cells = [nbformat.v4.new_code_cell(textwrap.dedent(c)) for c in cells]
    book.metadata['kernelspec'] = dict(name='python3', display_name='Python 3',
                                       language='python')
    return nbformat.writes(book)


class ReportsTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.repo = self.folder.name
        self.addCleanup(self.folder.cleanup)

    def report(self, name='daily', settings=None, source=None, file='report.ipynb'):
        folder = Path(self.repo, reports.REPORTS_FOLDER, name)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'report.yaml').write_text(yaml.safe_dump(settings or {}))
        if source is not None:
            (folder / file).write_text(source)
        return folder

    # ------------------------------------------------------------------ settings

    def test_settings_are_read_with_their_defaults(self):
        self.report(source=notebook('1'))
        found = reports.load(self.repo, 'daily')
        self.assertEqual(found, dict(
            name='daily', kind='notebook', source='report.ipynb', title='daily',
            schedule=None, after=[], recipients=[], role='viewer',
        ))

    def test_wrong_settings_say_what_is_wrong(self):
        cases = [
            (dict(kind='pdf'), 'kind is notebook, python or quarto'),
            (dict(role='owner'), 'role is one of'),
            (dict(schedule='every day'), 'not a cron expression'),
            (dict(after='sales'), 'after and recipients are lists'),
            (dict(recipients='ana@example.com'), 'after and recipients are lists'),
            (dict(source='../secrets.ipynb'), 'is not in its folder'),
            (dict(source='missing.ipynb'), 'is not in its folder'),
        ]
        for settings, message in cases:
            with self.subTest(settings=settings):
                self.report(settings=settings, source=notebook('1'))
                with self.assertRaisesRegex(ReportError, message):
                    reports.load(self.repo, 'daily')

    def test_names_files_and_yaml_are_checked(self):
        for name in ('../daily', 'Daily', '', 'a' * 65, 'daily/x'):
            with self.subTest(name=name):
                with self.assertRaisesRegex(ReportError, 'is not a report name'):
                    reports.load(self.repo, name)
        with self.assertRaisesRegex(ReportError, 'report.yaml is missing'):
            reports.load(self.repo, 'nothing')
        folder = self.report(source=notebook('1'))
        (folder / 'report.yaml').write_text('kind: [notebook')
        with self.assertRaisesRegex(ReportError, 'is not YAML'):
            reports.load(self.repo, 'daily')
        (folder / 'report.yaml').write_text('- a list')
        with self.assertRaisesRegex(ReportError, 'mapping of settings'):
            reports.load(self.repo, 'daily')

    def test_the_list_shows_a_broken_report_with_its_error(self):
        self.report('good', source=notebook('1'))
        self.report('broken', settings=dict(kind='pdf'), source=notebook('1'))
        Path(self.repo, reports.REPORTS_FOLDER, 'not_a_report').mkdir()
        found = {r['name']: r for r in reports.listed(self.repo)}
        self.assertEqual(sorted(found), ['broken', 'good'])
        self.assertIn('kind is notebook, python or quarto', found['broken']['error'])
        self.assertIsNone(found['good']['latest'])
        self.assertEqual(reports.listed(os.path.join(self.repo, 'missing')), [])

    # ------------------------------------------------------------------ rendering

    def test_a_notebook_renders_to_html_with_its_outputs(self):
        self.report(settings=dict(title='Daily sales'), source=notebook(
            "import os\nprint('total', 6 * 7)",
            "print('repo', os.environ['MAGE_REPO_PATH'])",
            "open('scratch.txt', 'w').write('x')",
        ))
        record = reports.render(self.repo, 'daily')
        self.assertEqual(record['status'], 'succeeded', record.get('error'))
        self.assertEqual(record['trigger'], 'on request')
        html = reports.render_file(self.repo, 'daily', 'latest').read_text()
        self.assertIn('total 42', html)
        self.assertIn(f'repo {os.path.abspath(self.repo)}', html)
        # The source folder is not where the render runs: it stays as written.
        self.assertFalse(Path(self.repo, reports.REPORTS_FOLDER, 'daily', 'scratch.txt').exists())
        folder = Path(self.repo, reports.RENDERS_DIR, 'daily', record['id'])
        self.assertEqual(sorted(p.name for p in folder.iterdir()),
                         ['render.json', 'report.html'])
        self.assertEqual(reports.renders(self.repo, 'daily')[0], record)
        self.assertEqual(reports.listed(self.repo)[0]['latest']['id'], record['id'])

    def test_a_failing_notebook_keeps_its_error_and_the_last_good_render(self):
        folder = self.report(source=notebook("print('fine')"))
        good = reports.render(self.repo, 'daily')
        (folder / 'report.ipynb').write_text(notebook("raise ValueError('no sales today')"))
        bad = reports.render(self.repo, 'daily')
        self.assertEqual(bad['status'], 'failed')
        self.assertIn("ValueError: no sales today", bad['error'])
        self.assertNotIn('\x1b[', bad['error'])
        self.assertNotIn('report.html', os.listdir(
            Path(self.repo, reports.RENDERS_DIR, 'daily', bad['id'])))
        self.assertEqual([r['status'] for r in reports.renders(self.repo, 'daily')],
                         ['failed', 'succeeded'])
        self.assertEqual(reports.render_file(self.repo, 'daily', 'latest').parent.name,
                         good['id'])
        with self.assertRaisesRegex(ReportError, f'No render {bad["id"]}'):
            reports.render_file(self.repo, 'daily', bad['id'])

    def test_a_render_that_runs_too_long_is_stopped_with_its_child_processes(self):
        folder = self.report(source=notebook('1'))
        script = folder / 'hang.sh'
        # A command that starts a child (as nbconvert starts a kernel) and waits on it.
        script.write_text('sleep 120 &\necho $! > "$1"\nwait\n')
        pid_file = Path(self.repo, 'child.pid')
        with mock.patch.object(reports, 'TIMEOUT_SECONDS', 1), \
                mock.patch.object(reports, 'TIMEOUT_GRACE_SECONDS', 1), \
                mock.patch.object(reports, '_command',
                                  return_value=['sh', str(script), str(pid_file)]):
            started = time.monotonic()
            record = reports.render(self.repo, 'daily')
        self.assertLess(time.monotonic() - started, 20)
        self.assertEqual(record['status'], 'failed')
        self.assertIn('took longer than', record['error'])
        child = int(pid_file.read_text())
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                os.kill(child, 0)
            except ProcessLookupError:
                break
            time.sleep(0.1)
        with self.assertRaises(ProcessLookupError):
            os.kill(child, 0)

    def test_any_failure_ends_the_render_failed_not_running(self):
        self.report(source=notebook('1'))
        for failure in (PermissionError('read-only folder'), OSError('no space left')):
            with self.subTest(failure=failure), \
                    mock.patch.object(reports.shutil, 'copytree', side_effect=failure):
                record = reports.render(self.repo, 'daily')
                self.assertEqual(record['status'], 'failed')
                self.assertIn(str(failure), record['error'])
                self.assertEqual(reports.renders(self.repo, 'daily')[0]['status'], 'failed')

    def test_render_ids_cannot_reach_outside_the_renders(self):
        self.report(source=notebook('1'))
        with self.assertRaisesRegex(ReportError, 'no successful render yet'):
            reports.render_file(self.repo, 'daily', 'latest')
        for render_id in ('../../report.yaml', '..', '', 'x/y', '20261206T000000Z-ab/..'):
            with self.subTest(render_id=render_id):
                with self.assertRaisesRegex(ReportError, 'No render'):
                    reports.render_file(self.repo, 'daily', render_id)

        # Another report's render is there to be found, and this report has renders of its
        # own (so daily/.. resolves): a path to the other is refused by its characters, not
        # because no file is at the end.
        Path(self.repo, reports.RENDERS_DIR, 'daily').mkdir(parents=True)
        other = Path(self.repo, reports.RENDERS_DIR, 'board', '20261206T000000Z-ab')
        other.mkdir(parents=True)
        (other / 'report.html').write_text('<html>board</html>')
        for render_id in ('../board/20261206T000000Z-ab', '../board/20261206T000000Z-ab/.'):
            with self.subTest(render_id=render_id):
                with self.assertRaisesRegex(ReportError, 'No render'):
                    reports.render_file(self.repo, 'daily', render_id)

    def test_the_renders_of_a_report_gone_a_week_are_dropped(self):
        self.report('kept', source=notebook('1'))
        for name in ('kept', 'gone_recently', 'gone_long_ago'):
            Path(self.repo, reports.RENDERS_DIR, name, '20261101T000000Z-aaaa').mkdir(
                parents=True)
        old = time.time() - 8 * 86400
        for path in (Path(self.repo, reports.RENDERS_DIR, 'gone_long_ago'),
                     Path(self.repo, reports.RENDERS_DIR, 'gone_long_ago',
                          '20261101T000000Z-aaaa')):
            os.utime(path, (old, old))
        Path(self.repo, reports.RENDERS_DIR, reports.SCHEDULE_FILE).write_text('{}')
        self.assertEqual(reports.prune_orphans(self.repo), ['gone_long_ago'])
        left = sorted(p.name for p in Path(self.repo, reports.RENDERS_DIR).iterdir())
        self.assertEqual(left, ['gone_recently', 'kept', reports.SCHEDULE_FILE])

    def test_old_renders_are_pruned(self):
        self.report(source=notebook('1'))
        folder = Path(self.repo, reports.RENDERS_DIR, 'daily')
        for day in range(reports.RENDERS_KEPT + 5):
            (folder / f'202611{day + 1:02d}T000000Z-abcd').mkdir(parents=True)
        reports._prune(self.repo, 'daily')
        kept = sorted(p.name for p in folder.iterdir())
        self.assertEqual(len(kept), reports.RENDERS_KEPT)
        self.assertEqual(kept[0], '20261106T000000Z-abcd')

    def test_a_render_left_running_by_a_stopped_process_shows_as_interrupted(self):
        self.report(source=notebook('1'))
        started = datetime.now(timezone.utc) - timedelta(
            seconds=reports.TIMEOUT_SECONDS + 600)
        for render_id, when in (('20261101T000000Z-aaaa', started),
                                ('20261102T000000Z-bbbb', datetime.now(timezone.utc))):
            folder = Path(self.repo, reports.RENDERS_DIR, 'daily', render_id)
            folder.mkdir(parents=True)
            (folder / 'render.json').write_text(json.dumps(dict(
                id=render_id, status='running', started_at=when.isoformat())))
        (folder.parent / '20261103T000000Z-cccc').mkdir()
        (folder.parent / '20261103T000000Z-cccc' / 'render.json').write_text('{not json')
        found = {r['id']: r for r in reports.renders(self.repo, 'daily')}
        self.assertEqual(found['20261101T000000Z-aaaa']['status'], 'failed')
        self.assertIn('Interrupted', found['20261101T000000Z-aaaa']['error'])
        self.assertEqual(found['20261102T000000Z-bbbb']['status'], 'running')
        self.assertEqual(len(found), 2)

    @unittest.skipUnless(shutil.which('quarto'), 'Quarto is not installed')
    def test_a_quarto_document_renders(self):
        self.report(settings=dict(kind='quarto'), file='report.qmd', source=textwrap.dedent('''
            ---
            title: Weekly numbers
            ---

            Sales grew **12 percent**.
        '''))
        record = reports.render(self.repo, 'daily')
        self.assertEqual(record['status'], 'succeeded', record.get('error'))
        html = reports.render_file(self.repo, 'daily', 'latest').read_text()
        self.assertIn('Weekly numbers', html)
        self.assertIn('12 percent', html)

    def test_a_quarto_report_without_quarto_says_how_to_get_it(self):
        self.report(settings=dict(kind='quarto'), file='report.qmd', source='# x\n')
        with mock.patch.object(reports.shutil, 'which', return_value=None):
            record = reports.render(self.repo, 'daily')
        self.assertEqual(record['status'], 'failed')
        self.assertIn('Quarto is not installed', record['error'])

    # ------------------------------------------------------------------ email

    def test_recipients_get_the_link_through_the_projects_email_settings(self):
        self.report(settings=dict(title='Daily sales', recipients=['ana@example.com']),
                    source=notebook('1'))
        config = SimpleNamespace(notification_config=dict(email_config=dict(
            smtp_host='smtp.example.com', smtp_mail_from='mage@example.com',
            to_emails=['ops@example.com'],
        )))
        with mock.patch('mage_ai.data_preparation.repo_manager.get_repo_config',
                        return_value=config), \
                mock.patch('mage_ai.services.email.email.send_email') as send, \
                mock.patch('mage_ai.settings.server.MAGE_PUBLIC_HOST', 'https://mage.example'):
            record = reports.render(self.repo, 'daily', trigger='schedule')
        self.assertEqual(record['email'], 'sent to 1')
        email_config = send.call_args.args[0]
        self.assertEqual(email_config.to_emails, ['ana@example.com'])
        self.assertEqual(send.call_args.kwargs['subject'], 'Report: Daily sales')
        self.assertIn(f'https://mage.example/reports/daily/{record["id"]}',
                      send.call_args.kwargs['message'])
        self.assertEqual(reports.renders(self.repo, 'daily')[0]['email'], 'sent to 1')

    def test_without_email_settings_or_when_sending_fails_the_render_says_so(self):
        self.report(settings=dict(recipients=['ana@example.com']), source=notebook('1'))
        with mock.patch('mage_ai.data_preparation.repo_manager.get_repo_config',
                        return_value=SimpleNamespace(notification_config=None)):
            record = reports.render(self.repo, 'daily')
        self.assertEqual(record['status'], 'succeeded')
        self.assertIn('no email settings', record['email'])
        # Kept with the render, for its history.
        self.assertIn('no email settings', reports.renders(self.repo, 'daily')[0]['email'])

        config = SimpleNamespace(notification_config=dict(email_config=dict(
            smtp_host='smtp.example.com', smtp_mail_from='mage@example.com')))
        with mock.patch('mage_ai.data_preparation.repo_manager.get_repo_config',
                        return_value=config), \
                mock.patch('mage_ai.services.email.email.send_email',
                           side_effect=OSError('connection refused')):
            record = reports.render(self.repo, 'daily')
        # The render's error with it: this render failed once in CI (3.12) without a reason.
        self.assertEqual(record['status'], 'succeeded', record.get('error'))
        self.assertEqual(record['email'], 'not sent: connection refused')
        self.assertEqual(reports.renders(self.repo, 'daily')[0]['email'],
                         'not sent: connection refused')

    def test_a_failed_render_is_not_emailed(self):
        self.report(settings=dict(recipients=['ana@example.com']),
                    source=notebook('raise ValueError()'))
        with mock.patch.object(reports, '_email') as email:
            record = reports.render(self.repo, 'daily')
        self.assertEqual(record['status'], 'failed')
        email.assert_not_called()

    # ------------------------------------------------------------------ what starts renders

    def test_a_schedule_renders_once_per_tick_and_starts_at_its_next_tick(self):
        self.report('hourly', settings=dict(schedule='0 * * * *'), source=notebook('1'))
        self.report('manual', source=notebook('1'))
        self.report('broken', settings=dict(schedule='0 * * * *', kind='x'),
                    source=notebook('1'))
        at = datetime(2026, 12, 6, 10, 30, tzinfo=timezone.utc)
        self.assertEqual(reports.due(self.repo, at), [])
        self.assertEqual(reports.due(self.repo, at + timedelta(minutes=20)), [])
        self.assertEqual(reports.due(self.repo, at + timedelta(minutes=31)), ['hourly'])
        self.assertEqual(reports.due(self.repo, at + timedelta(minutes=50)), [])
        # Down for five hours: the missed ticks render once.
        self.assertEqual(reports.due(self.repo, at + timedelta(hours=5)), ['hourly'])
        self.assertEqual(reports.due(self.repo, at + timedelta(hours=5, minutes=1)), [])

    def test_a_corrupt_schedule_state_starts_over(self):
        self.report('hourly', settings=dict(schedule='0 * * * *'), source=notebook('1'))
        state = Path(self.repo, reports.RENDERS_DIR, reports.SCHEDULE_FILE)
        state.parent.mkdir(parents=True)
        state.write_text('{broken')
        at = datetime(2026, 12, 6, 10, 30, tzinfo=timezone.utc)
        self.assertEqual(reports.due(self.repo, at), [])
        self.assertEqual(reports.due(self.repo, at + timedelta(hours=1)), ['hourly'])

    def test_reports_wait_on_their_pipelines(self):
        self.report('a', settings=dict(after=['sales', 'stock']), source=notebook('1'))
        self.report('b', settings=dict(after=['stock']), source=notebook('1'))
        self.report('c', source=notebook('1'))
        self.assertEqual(reports.after_pipeline(self.repo, 'stock'), ['a', 'b'])
        self.assertEqual(reports.after_pipeline(self.repo, 'sales'), ['a'])
        self.assertEqual(reports.after_pipeline(self.repo, 'other'), [])

        run = SimpleNamespace(pipeline_uuid='stock', id=7)
        with mock.patch.object(reports, 'render') as render:
            started = reports.on_pipeline_completed(self.repo, run)
            for name in started:
                reports.wait_for_render(self.repo, name, timeout=0.1)
            deadline = time.time() + 5
            while render.call_count < 2 and time.time() < deadline:
                time.sleep(0.05)
        self.assertEqual(started, ['a', 'b'])
        self.assertEqual(sorted(c.args[1] for c in render.call_args_list), ['a', 'b'])
        self.assertEqual({c.kwargs['trigger'] for c in render.call_args_list},
                         {'after stock run 7'})

    def test_one_render_of_a_report_at_a_time(self):
        self.report(source=notebook('1'))
        release = __import__('threading').Event()
        with mock.patch.object(reports, 'render', side_effect=lambda *a, **k: release.wait(5)):
            self.assertTrue(reports.render_in_background(self.repo, 'daily', 'schedule'))
            self.assertFalse(reports.render_in_background(self.repo, 'daily', 'schedule'))
            release.set()
            deadline = time.time() + 5
            while (os.path.abspath(self.repo), 'daily') in reports._running and \
                    time.time() < deadline:
                time.sleep(0.05)
            self.assertTrue(reports.render_in_background(self.repo, 'daily', 'schedule'))

    def test_at_most_max_parallel_renders_run_at_once(self):
        names = [f'r{i}' for i in range(5)]
        for name in names:
            self.report(name, source=notebook('1'))
        lock = __import__('threading').Lock()
        state = dict(now=0, most=0, done=0)

        def slow(*args, **kwargs):
            with lock:
                state['now'] += 1
                state['most'] = max(state['most'], state['now'])
            time.sleep(0.3)
            with lock:
                state['now'] -= 1
                state['done'] += 1

        with mock.patch.object(reports, 'render', side_effect=slow), \
                mock.patch.object(reports, '_slots', __import__('threading').BoundedSemaphore(2)):
            for name in names:
                self.assertTrue(reports.render_in_background(self.repo, name, 'schedule'))
            deadline = time.time() + 10
            while state['done'] < len(names) and time.time() < deadline:
                time.sleep(0.05)
        self.assertEqual(state['done'], len(names))
        self.assertEqual(state['most'], 2)

    def test_a_render_that_raises_frees_its_report(self):
        self.report(source=notebook('1'))
        with mock.patch.object(reports, 'render', side_effect=RuntimeError('disk full')):
            self.assertTrue(reports.render_in_background(self.repo, 'daily', 'schedule'))
            deadline = time.time() + 5
            while reports._running and time.time() < deadline:
                time.sleep(0.05)
        self.assertNotIn((os.path.abspath(self.repo), 'daily'), reports._running)

    def test_the_scheduler_tick_starts_due_reports_and_survives_errors(self):
        from mage_ai.orchestration import pipeline_scheduler_original as scheduler

        with mock.patch.object(scheduler, '_reports_checked_at', None), \
                mock.patch.object(reports, 'check', side_effect=OSError('read-only')) as check, \
                mock.patch.object(scheduler, 'get_repo_path', return_value=self.repo):
            scheduler.check_reports()
            # Once a minute, not on every pass.
            scheduler.check_reports()
        self.assertEqual(check.call_count, 1)

        with mock.patch.object(reports, 'on_pipeline_completed',
                               side_effect=ValueError('bad yaml')), \
                mock.patch.object(scheduler, 'get_repo_path', return_value=self.repo):
            scheduler._render_reports_after(SimpleNamespace(id=3, pipeline_uuid='p'))

    def test_link_uses_the_public_host(self):
        with mock.patch('mage_ai.settings.server.MAGE_PUBLIC_HOST', 'https://mage.example/'):
            self.assertEqual(reports.link('daily'), 'https://mage.example/reports/daily/latest')
        with mock.patch('mage_ai.settings.server.MAGE_PUBLIC_HOST', None):
            self.assertEqual(reports.link('daily', 'x'), 'http://localhost:6789/reports/daily/x')


LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({'store': ['a', 'b'], 'sales': [10, 32]})
'''


class ReportDatasetTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: Path(self.repo_path, datasets.FILE).unlink(missing_ok=True))
        self.addCleanup(lambda: shutil.rmtree(
            Path(self.repo_path, reports.REPORTS_FOLDER), ignore_errors=True))
        self.addCleanup(lambda: shutil.rmtree(
            Path(self.repo_path, reports.RENDERS_DIR), ignore_errors=True))
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=self.pipeline)
        Path(block.file_path).write_text(textwrap.dedent(LOAD))
        self.block_uuid = block.uuid
        datasets.register(self.repo_path, dict(
            id='store_sales', pipeline=self.pipeline.uuid, block=block.uuid))

    def run_once(self):
        from mage_ai.orchestration.fusion_verify import run_in_process
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        run = run_in_process(trigger_pipeline(self.pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')

    def test_a_dataset_is_not_ready_before_a_completed_run(self):
        with self.assertRaisesRegex(DatasetNotReady, 'has no completed run'):
            dataset('store_sales', repo_path=self.repo_path)
        with self.assertRaisesRegex(DatasetNotReady, r'No dataset missing .*store_sales'):
            dataset('missing', repo_path=self.repo_path)

    def test_a_dataset_whose_output_is_gone_says_so(self):
        self.run_once()
        stored = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)\
            .variable_manager.get_variable_object(
                self.pipeline.uuid, self.block_uuid, 'output_0',
                partition=datasets._latest_runs(
                    self.pipeline.uuid, self.block_uuid, 1)[0].pipeline_run.execution_partition)
        shutil.rmtree(stored.variable_path)
        with self.assertRaisesRegex(DatasetNotReady, 'is not stored at'):
            dataset('store_sales', repo_path=self.repo_path)

    def test_threads_of_an_app_give_their_database_session_back(self):
        # Streamlit runs each script run on a thread of its own: each thread's session held
        # a connection until it was collected, and a busy app could empty the pool.
        import threading

        from mage_ai.orchestration.db import db_connection

        self.run_once()
        held, errors = [], []

        def read():
            try:
                frame = dataset('store_sales', repo_path=self.repo_path)
                self.assertEqual(frame['sales'].sum(), 42)
                held.append(db_connection.session.registry.has())
            except Exception as error:
                errors.append(error)

        with mock.patch.dict(os.environ, MAGE_APP_PROCESS='1'):
            threads = [threading.Thread(target=read) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(held, [False] * 8)

    def test_a_report_reads_the_latest_output_of_a_dataset(self):
        self.run_once()
        frame = dataset('store_sales', repo_path=self.repo_path)
        self.assertEqual(frame['sales'].sum(), 42)
        self.assertEqual(dataset('store_sales', as_polars=True,
                                 repo_path=self.repo_path)['sales'].sum(), 42)

        folder = Path(self.repo_path, reports.REPORTS_FOLDER, 'store_report')
        folder.mkdir(parents=True)
        (folder / 'report.yaml').write_text('title: Store sales\n')
        (folder / 'report.ipynb').write_text(notebook(
            "from mage_ai.apps import dataset\n"
            "sales = dataset('store_sales')\n"
            "print('total sales', sales['sales'].sum())",
        ))
        record = reports.render(self.repo_path, 'store_report')
        self.assertEqual(record['status'], 'succeeded', record.get('error'))
        html = reports.render_file(self.repo_path, 'store_report', 'latest').read_text()
        self.assertIn('total sales 42', html)


class ReportsCliTest(unittest.TestCase):
    def setUp(self):
        from mage_ai.data_preparation.repo_manager import init_repo

        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.repo = os.path.join(self.folder.name, 'project')
        init_repo(self.repo)

    def mage(self, *args):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        return CliRunner().invoke(app, list(args))

    def test_list_render_and_history(self):
        folder = Path(self.repo, reports.REPORTS_FOLDER, 'daily')
        folder.mkdir(parents=True)
        (folder / 'report.yaml').write_text('schedule: "0 7 * * *"\nafter: [sales]\n')
        (folder / 'report.ipynb').write_text(notebook("print('rendered by the cli')"))
        broken = Path(self.repo, reports.REPORTS_FOLDER, 'broken')
        broken.mkdir()
        (broken / 'report.yaml').write_text('kind: pdf\n')

        listed = self.mage('reports', self.repo)
        self.assertEqual(listed.exit_code, 0, listed.output)
        self.assertIn('daily  notebook  schedule 0 7 * * *, after sales  not rendered yet',
                      listed.output)
        self.assertIn('kind is notebook, python or quarto', listed.output)
        self.assertIn('has no renders yet', self.mage('reports', self.repo, 'daily').output)

        rendered = self.mage('reports', self.repo, 'daily', '--render')
        self.assertEqual(rendered.exit_code, 0, rendered.output)
        self.assertIn('succeeded  mage reports', rendered.output)
        path = rendered.output.strip().splitlines()[-1]
        self.assertIn('rendered by the cli', Path(path).read_text())

        history = self.mage('reports', self.repo, 'daily')
        self.assertIn('succeeded  mage reports', history.output)
        self.assertIn('succeeded', self.mage('reports', self.repo).output)

    def test_failures_exit_non_zero(self):
        folder = Path(self.repo, reports.REPORTS_FOLDER, 'daily')
        folder.mkdir(parents=True)
        (folder / 'report.yaml').write_text('{}\n')
        (folder / 'report.ipynb').write_text(notebook("raise KeyError('store')"))
        failed = self.mage('reports', self.repo, 'daily', '--render')
        self.assertEqual(failed.exit_code, 1, failed.output)
        self.assertIn('failed', failed.output)
        history = self.mage('reports', self.repo, 'daily')
        self.assertIn("KeyError: 'store'", history.output)

        self.assertEqual(self.mage('reports', self.repo, 'missing').exit_code, 1)
        self.assertEqual(self.mage('reports', self.repo, '--render').exit_code, 2)
        self.assertEqual(self.mage('reports', self.folder.name).exit_code, 2)

    def test_a_project_without_reports_says_how_to_add_one(self):
        empty = self.mage('reports', self.repo)
        self.assertEqual(empty.exit_code, 0, empty.output)
        self.assertIn('No reports: add reports/<name>/report.yaml', empty.output)


class PythonReportTest(unittest.TestCase):
    SCRIPT = textwrap.dedent('''\
        import math

        # %% [markdown]
        # # Weekly numbers
        #
        # Sales by store.

        # %%
        print('root', math.isqrt(1764))

        # %% A titled cell
        print('second cell')
        # %%
    ''')

    def test_a_percent_format_script_is_split_into_cells(self):
        book = nbformat.reads(reports.notebook_of_script(self.SCRIPT, 'Weekly'), as_version=4)
        self.assertEqual([c.cell_type for c in book.cells],
                         ['code', 'markdown', 'code', 'code'])
        self.assertEqual(book.cells[0].source, 'import math')
        self.assertEqual(book.cells[1].source, '# Weekly numbers\n\nSales by store.')
        self.assertEqual(book.cells[3].source, "print('second cell')")
        self.assertEqual(book.metadata['title'], 'Weekly')
        self.assertEqual(nbformat.reads(reports.notebook_of_script(''), as_version=4).cells, [])

    def test_a_python_report_renders_with_its_markdown(self):
        with tempfile.TemporaryDirectory() as repo:
            folder = Path(repo, reports.REPORTS_FOLDER, 'weekly')
            folder.mkdir(parents=True)
            (folder / 'report.yaml').write_text('kind: python\ntitle: Weekly numbers\n')
            (folder / 'report.py').write_text(self.SCRIPT)
            record = reports.render(repo, 'weekly')
            self.assertEqual(record['status'], 'succeeded', record.get('error'))
            html = reports.render_file(repo, 'weekly', 'latest').read_text()
            self.assertIn('root 42', html)
            self.assertIn('Sales by store.', html)
            self.assertIn('<title>Weekly numbers</title>', html)
            self.assertEqual(sorted(p.name for p in folder.iterdir()),
                             ['report.py', 'report.yaml'])


class RenderEnvironmentTest(unittest.TestCase):
    def test_the_render_gets_this_processs_variables_folder(self):
        from mage_ai.settings.repo import get_variables_dir

        with tempfile.TemporaryDirectory() as folder:
            repo = os.path.join(folder, 'shop')
            os.makedirs(repo)
            cases = [
                ({'MAGE_DATA_DIR': os.path.join(folder, 'data')}, os.path.join(folder, 'data')),
                ({'MAGE_DATA_DIR': repo}, repo),
            ]
            for env, expected in cases:
                with self.subTest(env=env), mock.patch.dict(os.environ, env):
                    found = environment.data_dir(repo)
                    self.assertEqual(found, expected)
                    # The child resolves the same folder from it.
                    with mock.patch.dict(os.environ, {'MAGE_DATA_DIR': found}):
                        child = get_variables_dir(repo_path=repo)
                    self.assertEqual(os.path.abspath(child),
                                     os.path.abspath(get_variables_dir(repo_path=repo)))
            # From metadata.yaml, with no MAGE_DATA_DIR.
            Path(repo, 'metadata.yaml').write_text(
                f'variables_dir: {os.path.join(folder, "vars")}\n')
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop('MAGE_DATA_DIR', None)
                self.assertEqual(environment.data_dir(repo), os.path.join(folder, 'vars'))
            with mock.patch('mage_ai.settings.repo.get_variables_dir',
                            return_value='s3://bucket/vars/shop'):
                self.assertIsNone(environment.data_dir(repo))

    def test_the_render_uses_this_processs_database(self):
        env = environment.child_environment('/tmp/x')
        self.assertTrue(env['MAGE_DATABASE_CONNECTION_URL'].startswith('sqlite:////'))
        self.assertNotEqual(env.get('ENV'), 'test_mage')
        self.assertEqual(env['MAGE_REPO_PATH'], os.path.abspath('/tmp/x'))
