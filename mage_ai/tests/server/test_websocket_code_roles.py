"""
Running code through the kernel websocket takes the editor role. The socket asked the
project's update policy, which a viewer passes (viewers change some of the project's
settings), so a signed-in viewer ran any code on the server by sending a block's code
without a pipeline (L-288). The terminal already asked for the editor role.
"""
import asyncio
from unittest.mock import Mock, patch

from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.server.websocket_server import WebSocketServer
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user


class CodeTakesTheEditorRoleTest(DBTestCase):
    def setUp(self):
        super().setUp()
        Role.create_default_roles()
        WebSocketServer.clients = set()
        self.addCleanup(setattr, WebSocketServer, 'clients', set())
        for target in ('mage_ai.server.websocket_server.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)

    def send(self, user, message):
        """What the message started: kernel code, a pipeline run, a cancel."""
        client = WebSocketServer.__new__(WebSocketServer)
        client.write_message = Mock()
        client.request = Mock(headers={'Cookie': 'oauth_token=x'})
        with patch('mage_ai.api.middleware.user_from_cookie', return_value=user), \
                patch('mage_ai.server.websocket_server.get_active_kernel_client') as kernel, \
                patch('mage_ai.server.websocket_server.cancel_pipeline_execution') as cancel, \
                patch.object(WebSocketServer, '_WebSocketServer__execute_pipeline') as run:
            asyncio.run(client._WebSocketServer__on_message(dict(message)))
        return dict(code=kernel.called, execute_pipeline=run.called,
                    cancel_pipeline=cancel.called)

    def messages(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        return (
            ('code', dict(code="open('/tmp/x', 'w')", uuid='probe')),
            ('execute_pipeline', dict(execute_pipeline=True, pipeline_uuid=pipeline.uuid)),
            ('cancel_pipeline', dict(cancel_pipeline=True, pipeline_uuid=pipeline.uuid)),
        )

    def test_a_viewer_cannot_run_code(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        for kind, message in self.messages():
            with self.subTest(kind=kind):
                self.assertFalse(self.send(viewer, message)[kind])

    def test_an_editor_still_runs_code(self):
        editor = create_user(roles_new=[Role.get_role('Editor')])
        for kind, message in self.messages():
            with self.subTest(kind=kind):
                self.assertTrue(self.send(editor, message)[kind])
