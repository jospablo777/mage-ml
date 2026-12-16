"""
MYSQL_SSL_MODE and MYSQL_SSL_CA of a profile reach Python blocks' MySQL connections (I-1056):
they were not read at all, so a profile that asked for a verified connection got whatever
mysql.connector does by default, unchecked. The modes are MySQL's, as the Rust blocks read
them; VERIFY_CA is refused, since this client always trusts the public CAs too.
"""
import unittest
from unittest.mock import MagicMock, patch

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.mysql import MySQL, tls_settings

PROFILE = dict(MYSQL_HOST='db', MYSQL_PORT=3306, MYSQL_USER='u', MYSQL_PASSWORD='p',
               MYSQL_DATABASE='shop')


class TlsSettingsTest(unittest.TestCase):
    def test_each_mode_gives_mysql_connector_its_arguments(self):
        self.assertEqual(tls_settings(None), {})
        self.assertEqual(tls_settings('preferred'), {})
        self.assertEqual(tls_settings('REQUIRED'), {})
        self.assertEqual(tls_settings('DISABLED'), dict(ssl_disabled=True))
        self.assertEqual(tls_settings('verify_identity'),
                         dict(ssl_verify_cert=True, ssl_verify_identity=True))

    def test_verify_identity_takes_the_ca_file(self):
        settings = tls_settings('VERIFY_IDENTITY', __file__)
        self.assertEqual(settings['ssl_ca'], __file__)

    def test_verify_ca_is_refused_with_what_to_use(self):
        with self.assertRaisesRegex(ValueError, 'VERIFY_IDENTITY'):
            tls_settings('VERIFY_CA')

    def test_an_unknown_mode_is_named(self):
        with self.assertRaisesRegex(ValueError, 'MYSQL_SSL_MODE VERIFY is not one of'):
            tls_settings('verify')


class ProfileTest(unittest.TestCase):
    def client(self, **keys):
        return MySQL.with_config(ConfigFileLoader(config=dict(PROFILE, **keys)))

    def test_the_profile_s_mode_and_ca_reach_the_connection(self):
        client = self.client(MYSQL_SSL_MODE='VERIFY_IDENTITY', MYSQL_SSL_CA=__file__)
        self.assertEqual(client.settings['ssl_verify_identity'], True)
        self.assertEqual(client.settings['ssl_verify_cert'], True)
        self.assertEqual(client.settings['ssl_ca'], __file__)
        self.assertNotIn('ssl_mode', client.settings)

    def test_a_profile_without_them_connects_as_before(self):
        client = self.client()
        self.assertFalse(any(key.startswith('ssl') for key in client.settings))
        self.assertEqual(client.ssl_mode, 'PREFERRED')

    def test_required_refuses_an_unencrypted_connection(self):
        client = self.client(MYSQL_SSL_MODE='REQUIRED')
        plain = MagicMock(is_secure=False)
        with patch('mage_ai.io.mysql.connect', return_value=plain):
            with self.assertRaisesRegex(ConnectionError, 'offered no TLS'):
                client.open()
        plain.close.assert_called_once()

    def test_required_keeps_an_encrypted_connection(self):
        client = self.client(MYSQL_SSL_MODE='REQUIRED')
        secure = MagicMock(is_secure=True)
        with patch('mage_ai.io.mysql.connect', return_value=secure), \
                patch('mage_ai.io.mysql.keep_alive'):
            client.open()
        secure.close.assert_not_called()

    def test_tls_modes_keep_loads_on_mysql_connector(self):
        client = self.client(MYSQL_SSL_MODE='REQUIRED')
        client._ctx = MagicMock(in_transaction=False)
        self.assertIsNone(client._MySQL__native_connection())
