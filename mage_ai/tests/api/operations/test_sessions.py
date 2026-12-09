import json
import os
from datetime import datetime
from unittest.mock import patch

from freezegun import freeze_time

from mage_ai.api.operations import constants
from mage_ai.authentication.ldap import LDAPConnection
from mage_ai.authentication.oauth2 import encode_token
from mage_ai.orchestration.db.models.oauth import Oauth2AccessToken, Role, User
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user


class SessionOperationTests(BaseApiTestCase):
    @freeze_time(datetime(3000, 1, 1))
    async def test_execute_create(self):
        password = 'password'
        user = create_user(password=password)

        operation = self.build_operation(
            action=constants.CREATE,
            payload=dict(
                session=dict(
                    email=user.email,
                    password=password,
                )
            ),
            resource='sessions',
            user=None,
        )
        response = await operation.execute()

        access_token = Oauth2AccessToken.query.filter(
            Oauth2AccessToken.user_id == user.id
        ).first()

        self.assertEqual(
            response['session']['token'],
            encode_token(access_token.token, access_token.expires),
        )

    async def test_an_unknown_email_and_a_user_without_a_password_are_refused_alike(self):
        from mage_ai.authentication import passwords

        no_password = create_user()
        no_password.update(password_hash=None)
        wrong = create_user(password='password')
        checked = []
        real = passwords.verify_password

        def counting(password, hashed):
            checked.append(hashed)
            return real(password, hashed)

        responses = []
        with patch('mage_ai.api.resources.SessionResource.verify_password', counting):
            for email in (wrong.email, 'nobody@example.com', no_password.email):
                operation = self.build_operation(
                    action=constants.CREATE,
                    payload=dict(session=dict(email=email, password='not password')),
                    resource='sessions',
                    user=None,
                )
                responses.append(await operation.execute())

        # One message for all three, and a bcrypt check for each: an unknown email was
        # refused at once, and a user without a password raised on the missing hash.
        messages = {r['error']['message'] for r in responses}
        self.assertEqual(messages, {'Email/username and/or password invalid.'})
        self.assertEqual(len(checked), 3)
        self.assertEqual(checked[1], checked[2])
        self.assertEqual(checked[1], passwords.unmatchable_hash())

    @freeze_time(datetime(3000, 1, 1))
    async def test_execute_create_with_disable_notebook_edits(self):
        password = 'password'
        user = create_user(password=password)

        with patch('mage_ai.api.policies.BasePolicy.DISABLE_NOTEBOOK_EDIT_ACCESS', 1):
            with patch(
                'mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', 1
            ):
                with patch(
                    'mage_ai.api.policies.BasePolicy.REQUIRE_USER_PERMISSIONS', 0
                ):
                    operation = self.build_operation(
                        action=constants.CREATE,
                        payload=dict(
                            session=dict(
                                email=user.email,
                                password=password,
                            )
                        ),
                        resource='sessions',
                        user=None,
                    )
                    response = await operation.execute()

                    access_token = (
                        Oauth2AccessToken.query.filter(
                            Oauth2AccessToken.user_id == user.id
                        )
                        .order_by(Oauth2AccessToken.created_at.desc())
                        .first()
                    )

                    self.assertEqual(
                        response['session']['token'],
                        encode_token(access_token.token, access_token.expires),
                    )

    async def test_execute_create_failed(self):
        password = 'password'
        user = create_user(password=password)

        operation = self.build_operation(
            action=constants.CREATE,
            payload=dict(
                session=dict(
                    email=user.email,
                    password='not password',
                )
            ),
            resource='sessions',
            user=None,
        )
        response = await operation.execute()

        self.assertIsNotNone(response['error'])

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_login(self, mock_authenticate, mock_authorize):
        mock_authenticate.return_value = (True, "Julius_Novachrono", dict())
        mock_authorize.return_value = True

        username = "novachrono"
        operation = self.build_operation(
            action=constants.CREATE,
            payload=dict(
                session=dict(
                    email=username,
                    password="Wizard King",
                )
            ),
            resource='sessions',
            user=None,
        )
        await operation.execute()

        mock_authenticate.assert_called_once_with("novachrono", "Wizard King")
        mock_authorize.assert_called_once_with("Julius_Novachrono")
        self.assertIsNotNone(User.query.filter(User.username == username).first())

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_login_unauthenticated(self, mock_authenticate, mock_authorize):
        mock_authenticate.return_value = (False, "", dict())
        mock_authorize.return_value = False

        username = "licht"
        operation = self.build_operation(
            action=constants.CREATE,
            payload=dict(
                session=dict(
                    email=username,
                    password="Golden Dawn",
                )
            ),
            resource='sessions',
            user=None,
        )
        response = await operation.execute()

        mock_authenticate.assert_called_once_with("licht", "Golden Dawn")
        mock_authorize.assert_not_called()
        self.assertIsNone(User.query.filter(User.username == username).first())
        self.assertIsNotNone(response['error'])

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_login_unauthorized(self, mock_authenticate, mock_authorize):
        mock_authenticate.return_value = (True, "Yami_Sukehiro", dict())
        mock_authorize.return_value = False

        username = "yami"
        operation = self.build_operation(
            action=constants.CREATE,
            payload=dict(
                session=dict(
                    email=username,
                    password="black bull",
                )
            ),
            resource='sessions',
            user=None,
        )
        response = await operation.execute()

        mock_authenticate.assert_called_once_with("yami", "black bull")
        mock_authorize.assert_called_once_with("Yami_Sukehiro")
        self.assertIsNone(User.query.filter(User.username == username).first())
        self.assertIsNotNone(response['error'])

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_login_with_role_mapping(
        self, mock_authenticate, mock_authorize
    ):
        mock_authenticate.return_value = (
            True,
            "Yami_Sukehiro",
            dict(memberOf=['Admin']),
        )
        mock_authorize.return_value = True

        Role.create_default_roles()

        with patch.dict(
            os.environ, dict(LDAP_ROLES_MAPPING=json.dumps(dict(Admin=['Admin'])))
        ):
            username = self.faker.email()
            operation = self.build_operation(
                action=constants.CREATE,
                payload=dict(
                    session=dict(
                        email=username,
                        password="black bull",
                    )
                ),
                resource='sessions',
                user=None,
            )
            await operation.execute()

            mock_authenticate.assert_called_once_with(username, "black bull")
            mock_authorize.assert_called_once_with("Yami_Sukehiro")
            user = User.query.filter(User.username == username).first()
            self.assertIsNotNone(user)
            self.assertEqual(user.roles_new[0].name, 'Admin')

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_update_roles_on_login(self, mock_authenticate, mock_authorize):
        mock_authenticate.return_value = (
            True,
            "Yami_Sukehiro",
            dict(memberOf=['Admin']),
        )
        mock_authorize.return_value = True

        Role.create_default_roles()

        username = self.faker.email()

        User.create(
            username=username,
            email=username,
            roles_new=[Role.query.filter(Role.name == 'Admin').first()],
        )

        with patch.dict(
            os.environ,
            dict(
                LDAP_ROLES_MAPPING=json.dumps(dict(Admin=['Editor'])),
                UPDATE_ROLES_ON_LOGIN='1',
            ),
        ):
            operation = self.build_operation(
                action=constants.CREATE,
                payload=dict(
                    session=dict(
                        email=username,
                        password="black bull",
                    )
                ),
                resource='sessions',
                user=None,
            )
            await operation.execute()

            mock_authenticate.assert_called_once_with(username, "black bull")
            mock_authorize.assert_called_once_with("Yami_Sukehiro")
            user = User.query.filter(User.username == username).first()
            self.assertIsNotNone(user)
            self.assertEqual(user.roles_new[0].name, 'Editor')


class SignInLimitTests(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        from mage_ai.authentication import sign_in_limits

        sign_in_limits.reset()
        self.addCleanup(sign_in_limits.reset)

    async def sign_in(self, email, password):
        return await self.build_operation(
            action=constants.CREATE,
            payload=dict(session=dict(email=email, password=password)),
            resource='sessions',
            user=None,
        ).execute()

    @patch('mage_ai.authentication.sign_in_limits.WINDOW_SECONDS', 60)
    @patch('mage_ai.authentication.sign_in_limits.MAX_FAILURES', 3)
    async def test_an_account_with_too_many_failures_waits_for_the_window(self):
        """A password could be guessed as fast as parallel requests went."""
        user = create_user(password='password')
        clock = [1000.0]
        with patch('mage_ai.authentication.sign_in_limits.time.monotonic', lambda: clock[0]):
            for _ in range(3):
                self.assertIn('error', await self.sign_in(user.email, 'guess'))
            # The right password too, until the window passes; other accounts sign in.
            refused = await self.sign_in(user.email.upper(), 'password')
            self.assertEqual(refused['error']['code'], 429, refused)
            other = create_user(password='password')
            self.assertNotIn('error', await self.sign_in(other.email, 'password'))
            clock[0] += 61
            self.assertNotIn('error', await self.sign_in(user.email, 'password'))

    @patch('mage_ai.api.resources.SessionResource.AUTHENTICATION_MODE', 'ldap')
    @patch.object(LDAPConnection, 'authorize')
    @patch.object(LDAPConnection, 'authenticate')
    async def test_ldap_unknown_users_and_wrong_passwords_read_the_same(
        self, mock_authenticate, mock_authorize,
    ):
        """Two messages told which usernames the directory has."""
        messages = []
        for found in ('', 'cn=known'):
            mock_authenticate.return_value = (False, found, dict())
            response = await self.sign_in('someone', 'guess')
            messages.append(response['error']['message'])
        self.assertEqual(messages[0], messages[1])


class EmailCaseTest(BaseApiTestCase):
    """Mail addresses are compared without case: a phone keyboard that capitalized the first
    letter made the sign-in fail, and a second account could differ from another by case."""

    async def sign_in(self, email, password='password'):
        return await self.build_operation(
            action=constants.CREATE,
            payload=dict(session=dict(email=email, password=password)),
            resource='sessions',
            user=None,
        ).execute()

    async def test_an_email_signs_in_in_another_case(self):
        user = create_user(email='analyst@example.com', password='password')
        response = await self.sign_in('Analyst@Example.com')
        self.assertIn('session', response, response)
        token = Oauth2AccessToken.query.filter(Oauth2AccessToken.user_id == user.id).first()
        self.assertIsNotNone(token)

    async def test_a_second_account_in_another_case_is_refused(self):
        create_user(email='owner@example.com', password='password')
        response = await self.build_operation(
            action=constants.CREATE,
            payload=dict(user=dict(
                email='OWNER@example.com', password='password1', password_confirmation='password1',
                username='second_owner',
            )),
            resource='users',
        ).execute()
        self.assertIn('already taken', response['error']['message'])
