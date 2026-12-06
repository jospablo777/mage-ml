"""
Data apps through the API (resource data_apps): listed with their state by the roles each
app allows, the log shown to editors only, stopped and restarted by editors, and the
refusals answered 400, 403, 404 and 502, not 500.
"""
import shutil
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.api.operations import constants
from mage_ai.apps import data_apps
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.apps.test_data_apps import fake_command
from mage_ai.tests.factory import create_user


class DataAppsApiTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        for target, value in (('mage_ai.apps.data_apps.command', fake_command),
                              ('mage_ai.apps.data_apps.installed', lambda framework: True),
                              ('mage_ai.apps.data_apps.manager', data_apps.AppManager())):
            patcher = patch(target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(lambda: data_apps.manager.stop_all())
        for folder in (data_apps.APPS_FOLDER, data_apps.STATE_DIR):
            self.addCleanup(shutil.rmtree, Path(self.repo_path, folder), True)
        for name, role in (('open_app', 'viewer'), ('board_app', 'admin'),
                           ('broken_app', 'viewer')):
            folder = Path(self.repo_path, data_apps.APPS_FOLDER, name)
            folder.mkdir(parents=True, exist_ok=True)
            (folder / 'app.yaml').write_text(yaml.safe_dump(dict(framework='dash', role=role)))
            (folder / 'app.py').write_text('\n')
        bad = Path(self.repo_path, data_apps.APPS_FOLDER, 'wrong_app')
        bad.mkdir(parents=True, exist_ok=True)
        (bad / 'app.yaml').write_text('framework: flask\n')

    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return (response.get('error') or {}).get('code'), response

    async def test_roles_state_log_stop_and_restart(self):
        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        editor = create_user(roles_new=[Role.get_role('Editor')])
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            code, listed = await self.answer(action=constants.LIST, resource='data_apps',
                                             user=viewer)
            self.assertIsNone(code, listed)
            self.assertEqual([a['name'] for a in listed['data_apps']],
                             ['broken_app', 'open_app'])
            self.assertEqual({a['state'] for a in listed['data_apps']}, {'stopped'})
            self.assertEqual(listed['data_apps'][1]['path'], '/apps/open_app/')
            code, listed = await self.answer(action=constants.LIST, resource='data_apps',
                                             user=editor)
            self.assertIn('wrong_app', [a['name'] for a in listed['data_apps']])

            code, hidden = await self.answer(action=constants.DETAIL, resource='data_apps',
                                             pk='board_app', user=editor)
            self.assertEqual(code, 404, hidden)
            code, detail = await self.answer(action=constants.DETAIL, resource='data_apps',
                                             pk='open_app', user=viewer)
            self.assertIsNone(code, detail)
            self.assertIsNone(detail['data_app']['log'])

            code, refused = await self.answer(
                action=constants.UPDATE, resource='data_apps', pk='open_app', user=viewer,
                payload={'data_app': {'action': 'restart'}})
            self.assertEqual(code, 403, refused)
            code, restarted = await self.answer(
                action=constants.UPDATE, resource='data_apps', pk='open_app', user=editor,
                payload={'data_app': {'action': 'restart'}})
            self.assertIsNone(code, restarted)
            self.assertEqual(restarted['data_app']['state'], 'running')
            self.assertIn('listening on', restarted['data_app']['log'])
            code, stopped = await self.answer(
                action=constants.UPDATE, resource='data_apps', pk='open_app', user=editor,
                payload={'data_app': {'action': 'stop'}})
            self.assertEqual(stopped['data_app']['state'], 'stopped')

    async def test_refusals(self):
        for payload, expected in (({'action': 'explode'}, 400), ({'action': ''}, 400),
                                  ({'action': 3}, 400), ({}, None)):
            with self.subTest(payload=payload):
                code, response = await self.answer(
                    action=constants.UPDATE, resource='data_apps', pk='open_app',
                    payload={'data_app': payload})
                if expected:
                    self.assertEqual(code, expected, response)
        code, response = await self.answer(action=constants.DETAIL, resource='data_apps',
                                           pk='wrong_app')
        self.assertEqual(code, 404, response)
        self.assertIn('framework is streamlit', response['error']['message'])
        code, response = await self.answer(
            action=constants.UPDATE, resource='data_apps', pk='broken_app',
            payload={'data_app': {'action': 'restart'}})
        self.assertEqual(code, 502, response)
        self.assertIn('no module named sales', response['error']['message'])
