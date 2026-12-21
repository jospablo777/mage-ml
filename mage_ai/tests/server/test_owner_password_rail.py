"""
A new owner gets the password "admin" wherever the server listens, as in every MageML before
0.9.8, unless DEFAULT_OWNER_PASSWORD names another. 0.9.8 gave the owner of a server others
can reach (a container, --host 0.0.0.0) a random password instead. An owner still on "admin"
is logged at every start, as an error on a server others can reach.
"""
import os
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

    def test_a_new_owner_gets_admin_wherever_the_server_listens(self):
        for host in ('', '0.0.0.0', 'localhost'):
            with self.subTest(host=host):
                self.remove_users()
                server.initialize_user_authentication(ProjectType.STANDALONE, host=host)
                self.assertTrue(verify_password('admin', self.owner().password_hash))
                self.assertFalse(os.path.exists(
                    os.path.join(self.secrets, 'initial_owner_password')))

    def test_a_chosen_password_is_used_as_given(self):
        os.environ['DEFAULT_OWNER_PASSWORD'] = 'chosen-by-the-operator'
        server.initialize_user_authentication(ProjectType.STANDALONE, host='0.0.0.0')
        self.assertTrue(verify_password('chosen-by-the-operator', self.owner().password_hash))

    def test_an_owner_still_on_admin_is_an_error_on_a_reachable_server(self):
        server.initialize_user_authentication(ProjectType.STANDALONE, host='localhost')
        with self.assertLogs(server.logger, 'ERROR') as logs:
            server.initialize_user_authentication(ProjectType.STANDALONE, host='0.0.0.0')
        self.assertIn('default password', '\n'.join(logs.output))
