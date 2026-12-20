import asyncio
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch

import tornado.httputil
import tornado.ioloop
import tornado.web
from tornado.testing import AsyncHTTPTestCase

import mage_ai.server.server as server_module
from mage_ai.authentication.passwords import create_bcrypt_hash, generate_salt
from mage_ai.data_preparation.repo_manager import ProjectType, get_project_uuid
from mage_ai.orchestration.db.models.oauth import (
    Oauth2Application,
    Permission,
    Role,
    User,
    UserRole,
)
from mage_ai.server.server import (
    initialize_user_authentication,
    make_app,
    replace_base_path,
)
from mage_ai.tests.base_test import AsyncDBTestCase


def request_to(uri: str) -> tornado.httputil.HTTPServerRequest:
    # Tornado 6.6 deprecates the method and uri arguments for start_line.
    return tornado.httputil.HTTPServerRequest(
        start_line=tornado.httputil.RequestStartLine('GET', uri, 'HTTP/1.1'),
        headers=tornado.httputil.HTTPHeaders({'Host': 'localhost'}),
    )


class ServerTests(AsyncDBTestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)

        super().setUp()

    def tearDown(self):
        self.loop.close()
        tornado.ioloop.IOLoop.instance().stop()

        # clean up oauth models
        Oauth2Application.query.delete()
        Permission.query.delete()
        UserRole.query.delete()
        Role.query.delete()
        User.query.delete()

        super().tearDown()

    def test_make_app(self):
        app = make_app()

        self.assertIsNotNone(app)

    @patch('mage_ai.server.server.ROUTES_BASE_PATH', 'test_prefix')
    def test_make_app_with_update_routes(self):
        app = make_app(update_routes=True)
        request = request_to('/test_prefix')
        handler = app.default_router.find_handler(request)
        self.assertIsNotNone(handler)

        request = request_to('/test_prefix/pipelines')
        handler = app.default_router.find_handler(request)
        self.assertIsNotNone(handler)

        request = request_to('/pipelines')
        handler = app.default_router.find_handler(request)
        self.assertIsNone(handler)

    @patch('mage_ai.server.server.REQUESTS_BASE_PATH', 'random-test-string-1hasdfh')
    @patch('mage_ai.server.server.get_variables_dir')
    def test_replace_base_path(self, mock_variables_dir):
        # A folder of its own: in the package folder, two workers wrote the same one at once.
        variables_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, variables_dir, True)
        mock_variables_dir.return_value = variables_dir
        with patch(
            'mage_ai.server.server.BASE_PATH_EXPORTS_FOLDER',
            'base_path_test',
        ):
            replace_base_path(base_path='test_prefix')

        test_dir = os.path.join(variables_dir, 'base_path_test')
        self.assertTrue(len(os.listdir(test_dir)) > 0)
        with open(os.path.join(test_dir, 'index.html'), 'r') as f:
            self.assertNotEqual(f.read().find('random-test-string-1hasdfh'), 0)
        shutil.rmtree(test_dir)

    @patch('mage_ai.server.server.REQUESTS_BASE_PATH', 'test_prefix')
    @patch('mage_ai.server.server.get_variables_dir')
    def test_replace_base_path_directory_exists(self, mock_variables_dir):
        variables_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, variables_dir, True)
        mock_variables_dir.return_value = variables_dir
        test_dir = os.path.join(variables_dir, 'base_path_test')
        os.makedirs(test_dir)
        with patch(
            'mage_ai.server.server.BASE_PATH_EXPORTS_FOLDER',
            'base_path_test',
        ):
            replace_base_path(base_path='test_prefix')

        self.assertTrue(len(os.listdir(test_dir)) > 0)
        shutil.rmtree(test_dir)

    @patch('mage_ai.server.server.REQUESTS_BASE_PATH', 'test_prefix')
    @patch('mage_ai.server.server.get_variables_dir')
    def test_replace_base_path_s3_directory(self, mock_variables_dir):
        mock_variables_dir.return_value = 's3://test-bucket/test-prefix'
        test_dir = os.path.join(self.repo_path, 'base_path_test')
        with patch(
            'mage_ai.server.server.DEFAULT_MAGE_DATA_DIR',
            test_dir,
        ):
            replace_base_path(base_path='test_prefix')

        self.assertTrue(len(os.listdir(os.path.join(test_dir, 'test'))) > 0)
        shutil.rmtree(test_dir)

    def test_initialize_user_authentication_standalone_project(self):
        initialize_user_authentication(ProjectType.STANDALONE)

        owner_role = Role.get_role(Role.DefaultRole.OWNER)
        self.assertTrue(len(owner_role.users) > 0)

        owner_user = User.query.filter(User.email == 'admin@admin.com').one_or_none()
        self.assertIsNotNone(owner_user)

    def test_initialize_user_authentication_standalone_project_with_custom_email(self):
        with patch('mage_ai.server.server.DEFAULT_OWNER_EMAIL', 'admin@mage.ai'), \
             patch('mage_ai.server.server.DEFAULT_OWNER_PASSWORD', 'magepassword'), \
             patch('mage_ai.server.server.DEFAULT_OWNER_USERNAME', 'mageuser'):

            initialize_user_authentication(ProjectType.STANDALONE)

            owner_role = Role.get_role(Role.DefaultRole.OWNER)
            self.assertTrue(len(owner_role.users) > 0)

            owner_user = User.query.filter(User.email == 'admin@mage.ai').one_or_none()
            self.assertIsNotNone(owner_user)
            self.assertEqual(owner_user.username, 'mageuser')

    def test_initialize_user_authentication_standalone_project_with_existing_owner(self):
        password_salt = generate_salt()
        Role.create_default_roles()
        owner_role = Role.get_role(Role.DefaultRole.OWNER)
        User.create(
            email='admin@admin.com',
            password_hash=create_bcrypt_hash('admin', password_salt),
            password_salt=password_salt,
            roles_new=[owner_role],
            username='admin',
        )
        initialize_user_authentication(ProjectType.STANDALONE)

        owner_role = Role.get_role(Role.DefaultRole.OWNER)
        self.assertTrue(len(owner_role.users) > 0)

        owner_user = User.query.filter(User.email == 'admin@admin.com').one_or_none()
        self.assertIsNotNone(owner_user)

    def test_initialize_user_authentication_subproject(self):
        initialize_user_authentication(ProjectType.SUB)

        project_uuid = get_project_uuid()
        project_uuid_truncated = project_uuid[:8]

        owner_role = Role.get_role(f'{Role.DefaultRole.OWNER}_{project_uuid_truncated}')
        self.assertTrue(len(owner_role.users) > 0)

        owner_user = User.query.filter(User.email == 'admin@admin.com').one_or_none()
        self.assertIsNotNone(owner_user)

    def test_initialize_user_authentication_subproject_with_existing_owner(self):
        password_salt = generate_salt()
        Role.create_default_roles()
        owner_role = Role.get_role(Role.DefaultRole.OWNER)
        User.create(
            email='admin@admin.com',
            password_hash=create_bcrypt_hash('admin', password_salt),
            password_salt=password_salt,
            roles_new=[owner_role],
            username='admin',
        )
        initialize_user_authentication(ProjectType.SUB)

        project_uuid = get_project_uuid()
        project_uuid_truncated = project_uuid[:8]
        owner_role = Role.get_role(f'{Role.DefaultRole.OWNER}_{project_uuid_truncated}')
        self.assertTrue(len(owner_role.users) == 0)

        owner_user = User.query.filter(User.email == 'admin@admin.com').one_or_none()
        self.assertIsNotNone(owner_user)

    def test_initialize_user_authentication_subproject_admin_exists(self):
        password_salt = generate_salt()
        owner_role = Role.get_role(Role.DefaultRole.OWNER)
        User.create(
            email='admin@admin.com',
            password_hash=create_bcrypt_hash('admin', password_salt),
            password_salt=password_salt,
            username='admin',
        )
        initialize_user_authentication(ProjectType.SUB)

        project_uuid = get_project_uuid()
        project_uuid_truncated = project_uuid[:8]
        owner_role = Role.get_role(f'{Role.DefaultRole.OWNER}_{project_uuid_truncated}')
        self.assertTrue(len(owner_role.users) == 0)

        owner_user = User.query.filter(User.email == 'admin@admin.com').one_or_none()
        self.assertIsNotNone(owner_user)

    def test_making_the_owner_user_does_not_wait(self):
        # It slept 5 seconds on the event loop, in case the tables did not exist yet. A
        # time limit failed on loaded CI runners, where hashing the password takes seconds;
        # no sleep is the check.
        import asyncio
        import threading
        import time

        slept = []
        real_sleep = time.sleep
        real_async_sleep = asyncio.sleep
        this_thread = threading.get_ident()

        # time.sleep is patched for the whole process: threads other tests left running
        # sleep too, and only this thread's sleeps count (I-552).
        def record(s, *a, **k):
            if threading.get_ident() != this_thread:
                return real_sleep(s)
            slept.append(s)

        def record_async(s, *a, **k):
            if threading.get_ident() != this_thread:
                return real_async_sleep(s, *a, **k)
            slept.append(s)
            return real_async_sleep(0)

        # The sleep was `from time import sleep` in the server module.
        with patch('time.sleep', side_effect=record), \
                patch('asyncio.sleep', side_effect=record_async), \
                patch.object(server_module, 'sleep', side_effect=record, create=True):
            initialize_user_authentication(ProjectType.STANDALONE)
        self.assertEqual([s for s in slept if s >= 1], [])


class StartServerTest(unittest.TestCase):
    def test_the_server_and_scheduler_migrate_before_the_scheduler_starts(self):
        """The server makes users at once, so the tables must exist before main runs."""
        from unittest.mock import MagicMock

        from mage_ai.shared.constants import InstanceType

        calls = MagicMock()
        with tempfile.TemporaryDirectory() as project, \
                patch.object(server_module, 'init_project_uuid'), \
                patch.object(server_module, 'set_repo_path'), \
                patch.object(server_module, 'set_db_schema'), \
                patch.object(server_module, 'get_project_type',
                             return_value=ProjectType.STANDALONE), \
                patch.object(server_module.signal, 'signal'), \
                patch.object(server_module, 'main', MagicMock()), \
                patch.object(server_module.asyncio, 'run', calls.main), \
                patch.object(server_module.database_manager, 'run_migrations',
                             calls.run_migrations), \
                patch.object(server_module.scheduler_manager, 'start_scheduler',
                             calls.start_scheduler), \
                patch.object(server_module.scheduler_manager, 'stop_scheduler'), \
                patch.object(server_module.shutdown_watchdog, 'arm'):
            # The shutdown watchdog would end this test process 30 s later (L-277).
            server_module.start_server(
                project=project, instance_type=InstanceType.SERVER_AND_SCHEDULER,
            )

        self.assertEqual(
            [name for name, _, _ in calls.mock_calls],
            ['run_migrations', 'start_scheduler', 'main'],
        )


class PageRoutesTest(unittest.TestCase):
    def test_every_top_level_page_has_a_route(self):
        """A page loaded directly (a refresh or a link) needs a route that serves the app."""
        import os
        import re

        from mage_ai.server import server as mage_server

        source = open(os.path.join(os.path.dirname(mage_server.__file__), 'server.py')).read()
        routes = set(re.findall(r"\(r'(/[\w\-]+)", source))
        pages = os.path.join(os.path.dirname(mage_server.__file__), '..', 'frontend', 'pages')
        names = {n.split('.')[0] for n in os.listdir(pages)}
        skipped = {'_app', '_document', '404', 'index', 'block-layout', 'pipeline-runs',
                   'oauth'}
        missing = sorted(f'/{n}' for n in names - skipped if f'/{n}' not in routes)
        self.assertEqual(missing, [])


class DefaultPasswordWarningTest(unittest.TestCase):
    def user(self, password, email='admin@admin.com'):
        from types import SimpleNamespace

        salt = generate_salt()
        return SimpleNamespace(
            email=email, password_hash=create_bcrypt_hash(password, salt), username='admin',
        )

    def test_an_owner_with_the_default_password_gets_a_warning(self):
        from mage_ai.server.server import default_password_warning

        warning = default_password_warning([self.user('admin')])
        self.assertIn('admin@admin.com still has the default password', warning)

    def test_no_warning_for_a_changed_password_or_no_password(self):
        from types import SimpleNamespace

        from mage_ai.server.server import default_password_warning

        self.assertIsNone(default_password_warning([self.user('a long passphrase')]))
        self.assertIsNone(default_password_warning([SimpleNamespace(password_hash=None)]))
        self.assertIsNone(default_password_warning([None]))


class NotFoundPageTest(AsyncHTTPTestCase):
    def get_app(self):
        from mage_ai.server.server import NotFoundPageHandler

        self.template_dir = tempfile.mkdtemp()
        with open(os.path.join(self.template_dir, '404.html'), 'w') as file:
            file.write('<html><body>This page could not be found</body></html>')
        return tornado.web.Application(
            [], default_handler_class=NotFoundPageHandler, template_path=self.template_dir,
        )

    def tearDown(self):
        shutil.rmtree(self.template_dir, ignore_errors=True)
        super().tearDown()

    def test_an_unknown_path_gets_the_apps_404_page(self):
        response = self.fetch('/no/such/page')
        self.assertEqual(response.code, 404)
        self.assertIn(b'This page could not be found', response.body)


class OpenBrowserTest(unittest.TestCase):
    def test_a_browser_that_does_not_answer_does_not_hold_the_server(self):
        # I-613: opened before the event loop, a browser the Mac could not reach held every
        # request for the AppleEvent's two minutes.
        import threading
        import time

        from mage_ai.server import server

        released = threading.Event()
        opened = []

        def slow(url):
            released.wait(10)
            opened.append(url)

        with patch.object(server.webbrowser, 'open_new_tab', side_effect=slow):
            start = time.monotonic()
            thread = server.open_browser('http://localhost:6789')
            self.assertLess(time.monotonic() - start, 1)
            self.assertTrue(thread.daemon)
            released.set()
            thread.join(5)
        self.assertEqual(opened, ['http://localhost:6789'])

    def test_a_browser_that_fails_is_logged_not_raised(self):
        from mage_ai.server import server

        with patch.object(server.webbrowser, 'open_new_tab', side_effect=OSError('no')):
            server.open_browser('http://localhost:6789').join(5)
