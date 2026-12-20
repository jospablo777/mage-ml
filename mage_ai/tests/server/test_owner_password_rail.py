"""
A server others can reach (a container, --host 0.0.0.0) created its owner with the password
every install starts with, "admin": anyone who reached it signed in as owner and could run
code on it. There the owner now gets a random password, written to a file only the server's
user reads, unless DEFAULT_OWNER_PASSWORD names one. On localhost "admin" stays.
"""
import os
import stat
import tempfile
from unittest.mock import patch

from mage_ai.authentication.passwords import verify_password
from mage_ai.data_preparation.repo_manager import ProjectType
from mage_ai.orchestration.db.models.oauth import User
from mage_ai.server import server
from mage_ai.tests.base_test import DBTestCase


class OwnerPasswordRailTest(DBTestCase):
    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.secrets = os.path.join(folder.name, 'secrets')
        patcher = patch('mage_ai.settings.secret_generation.jwt_secret_path',
                        return_value=os.path.join(self.secrets, 'jwt_secret'))
        patcher.start()
        self.addCleanup(patcher.stop)
        environment = patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop('DEFAULT_OWNER_PASSWORD', None)
        self.remove_users()

    def remove_users(self):
        from mage_ai.orchestration.db import db_connection

        User.query.delete()
        db_connection.session.commit()

    def owner(self):
        return User.query.filter(User.email == server.DEFAULT_OWNER_EMAIL).one()

    def test_a_reachable_server_gives_its_new_owner_a_random_password(self):
        for host in ('', '0.0.0.0'):
            with self.subTest(host=host):
                self.remove_users()
                with self.assertLogs(server.logger, 'WARNING') as logs:
                    server.initialize_user_authentication(ProjectType.STANDALONE, host=host)
                owner = self.owner()
                self.assertFalse(verify_password('admin', owner.password_hash))
                path = os.path.join(self.secrets, server.INITIAL_OWNER_PASSWORD_FILE)
                with open(path, encoding='utf-8') as file:
                    password = file.read().strip()
                self.assertTrue(verify_password(password, owner.password_hash))
                self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
                self.assertIn(password, '\n'.join(logs.output))

    def test_localhost_keeps_admin(self):
        server.initialize_user_authentication(ProjectType.STANDALONE, host='localhost')
        self.assertTrue(verify_password('admin', self.owner().password_hash))
        self.assertFalse(os.path.exists(
            os.path.join(self.secrets, server.INITIAL_OWNER_PASSWORD_FILE)))

    def test_a_chosen_password_is_used_as_given(self):
        os.environ['DEFAULT_OWNER_PASSWORD'] = 'chosen-by-the-operator'
        server.initialize_user_authentication(ProjectType.STANDALONE, host='0.0.0.0')
        self.assertTrue(verify_password('chosen-by-the-operator', self.owner().password_hash))

    def test_an_owner_still_on_admin_is_an_error_on_a_reachable_server(self):
        server.initialize_user_authentication(ProjectType.STANDALONE, host='localhost')
        with self.assertLogs(server.logger, 'ERROR') as logs:
            server.initialize_user_authentication(ProjectType.STANDALONE, host='0.0.0.0')
        self.assertIn('default password', '\n'.join(logs.output))
