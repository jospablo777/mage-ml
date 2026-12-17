"""
Scheduled reports through the API (resource data_reports): listed and read by the roles each
report allows, rendered on request by editors, one render at a time, and the refusals
answered 400, 403, 404 and 409, not 500.
"""
import shutil
import threading
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.api.operations import constants
from mage_ai.apps import reports
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user


class DataReportsApiTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: shutil.rmtree(Path(self.repo_path, reports.REPORTS_FOLDER),
                                              ignore_errors=True))
        self.addCleanup(lambda: shutil.rmtree(Path(self.repo_path, reports.RENDERS_DIR),
                                              ignore_errors=True))
        for name, role in (('open_report', 'viewer'), ('team_report', 'editor'),
                           ('board_report', 'admin')):
            self.report(name, dict(role=role, title=name.replace('_', ' ')))
        self.report('broken_report', dict(kind='pdf'))

    def report(self, name, settings):
        folder = Path(self.repo_path, reports.REPORTS_FOLDER, name)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'report.yaml').write_text(yaml.safe_dump(settings))
        (folder / 'report.ipynb').write_text('{}')

    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return (response.get('error') or {}).get('code'), response

    def users(self):
        Role.create_default_roles()
        return dict(
            viewer=create_user(roles_new=[Role.get_role('Viewer')]),
            editor=create_user(roles_new=[Role.get_role('Editor')]),
            admin=create_user(roles_new=[Role.get_role('Admin')]),
            nobody=create_user(),
        )

    async def test_each_role_lists_and_reads_the_reports_it_may_read(self):
        users = self.users()
        expected = dict(
            viewer=['open_report'],
            editor=['broken_report', 'open_report', 'team_report'],
            admin=['board_report', 'broken_report', 'open_report', 'team_report'],
        )
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            for role, names in expected.items():
                with self.subTest(role=role):
                    code, listed = await self.answer(action=constants.LIST,
                                                     resource='data_reports',
                                                     user=users[role])
                    self.assertIsNone(code, listed)
                    self.assertEqual(sorted(r['name'] for r in listed['data_reports']), names)
            code, refused = await self.answer(action=constants.LIST, resource='data_reports',
                                              user=users['nobody'])
            self.assertEqual(code, 403, refused)

            # A report above the reader's role is not found, as a missing one.
            code, hidden = await self.answer(action=constants.DETAIL, resource='data_reports',
                                             pk='board_report', user=users['editor'])
            self.assertEqual(code, 404, hidden)
            code, found = await self.answer(action=constants.DETAIL, resource='data_reports',
                                            pk='board_report', user=users['admin'])
            self.assertIsNone(code, found)
            self.assertEqual(found['data_report']['renders'], [])
            self.assertFalse(found['data_report']['rendering'])

            # Viewers read; rendering runs code, so editors only.
            with patch.object(reports, 'render_in_background', return_value=True) as start:
                code, viewer = await self.answer(
                    action=constants.CREATE, resource='data_reports', user=users['viewer'],
                    payload={'data_report': {'name': 'open_report'}})
                self.assertEqual(code, 403, viewer)
                code, hidden = await self.answer(
                    action=constants.CREATE, resource='data_reports', user=users['editor'],
                    payload={'data_report': {'name': 'board_report'}})
                self.assertEqual(code, 404, hidden)
                code, started = await self.answer(
                    action=constants.CREATE, resource='data_reports', user=users['editor'],
                    payload={'data_report': {'name': 'team_report'}})
                self.assertIsNone(code, started)
                self.assertTrue(started['data_report']['rendering'])
            start.assert_called_once_with(self.repo_path, 'team_report', 'on request')

    async def test_a_render_on_request_is_kept_and_a_second_one_waits(self):
        Path(self.repo_path, reports.REPORTS_FOLDER, 'open_report', 'report.ipynb').write_text(
            '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}')
        release = threading.Event()
        original = reports.render

        def slow(*args, **kwargs):
            release.wait(10)
            return original(*args, **kwargs)

        with patch.object(reports, 'render', side_effect=slow):
            code, first = await self.answer(action=constants.CREATE, resource='data_reports',
                                            payload={'data_report': {'name': 'open_report'}})
            self.assertIsNone(code, first)
            code, second = await self.answer(action=constants.CREATE, resource='data_reports',
                                             payload={'data_report': {'name': 'open_report'}})
            self.assertEqual(code, 409, second)
            self.assertIn('rendering already', second['error']['message'])
            code, listed = await self.answer(action=constants.LIST, resource='data_reports')
            rendering = {r['name']: r['rendering'] for r in listed['data_reports']}
            self.assertTrue(rendering['open_report'])
            release.set()
            record = None
            for _ in range(120):
                record = reports.wait_for_render(self.repo_path, 'open_report', timeout=0.5)
                if record and not reports.is_rendering(self.repo_path, 'open_report'):
                    break
        self.assertEqual(record['status'], 'succeeded', record)
        code, detail = await self.answer(action=constants.DETAIL, resource='data_reports',
                                         pk='open_report')
        self.assertEqual([r['id'] for r in detail['data_report']['renders']], [record['id']])
        self.assertEqual(detail['data_report']['latest']['trigger'], 'on request')

    async def test_bad_requests_are_400_and_404(self):
        for payload, code_expected in (({}, 400), ({'name': ''}, 400), ({'name': None}, 400),
                                       ({'name': 7}, 400), ({'name': 'missing'}, 404),
                                       ({'name': '../x'}, 404), ({'name': 'broken_report'}, 404)):
            with self.subTest(payload=payload):
                code, response = await self.answer(
                    action=constants.CREATE, resource='data_reports',
                    payload={'data_report': payload})
                self.assertEqual(code, code_expected, response)
        code, response = await self.answer(action=constants.DETAIL, resource='data_reports',
                                           pk='broken_report')
        self.assertEqual(code, 404, response)
        self.assertIn('kind is notebook, python or quarto', response['error']['message'])

    async def test_render_errors_are_for_editors(self):
        # The end of a notebook's traceback can hold code, data or what its author printed.
        import json
        from pathlib import Path

        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        editor = create_user(roles_new=[Role.get_role('Editor')])
        folder = Path(self.repo_path, reports.RENDERS_DIR, 'open_report', '20261206T010000Z-abcd')
        folder.mkdir(parents=True)
        (folder / 'render.json').write_text(json.dumps(dict(
            id='20261206T010000Z-abcd', status='failed', started_at='2026-12-06T01:00:00+00:00',
            error='KeyError: password=hunter2')))
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            for user, shown in ((viewer, False), (editor, True)):
                code, detail = await self.answer(action=constants.DETAIL,
                                                 resource='data_reports', pk='open_report',
                                                 user=user)
                self.assertIsNone(code, detail)
                text = json.dumps(detail)
                self.assertEqual('hunter2' in text, shown)
                self.assertEqual(detail['data_report']['latest']['status'], 'failed')
                code, listed = await self.answer(action=constants.LIST, resource='data_reports',
                                                 user=user)
                self.assertEqual('hunter2' in json.dumps(listed), shown)

    def test_rendering_takes_an_editor_who_may_read_the_report(self):
        # The resource asks may_read first and the policy lets only editors create, so
        # through the API neither half of may_render is reached alone.
        users = self.users()
        expected = dict(
            viewer=dict(open_report=False, team_report=False, board_report=False),
            editor=dict(open_report=True, team_report=True, board_report=False),
            admin=dict(open_report=True, team_report=True, board_report=True),
            nobody=dict(open_report=False, team_report=False, board_report=False),
        )
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True):
            for role, allowed in expected.items():
                for name, may in allowed.items():
                    with self.subTest(role=role, report=name):
                        report = reports.load(self.repo_path, name)
                        self.assertEqual(reports.may_render(users[role], report), may)
