"""
I-1088: session cookies were signed with the fixed key 'materia' on a server without
JWT_SECRET, so anyone could sign a cookie's expiry. Without JWT_SECRET the server now makes a
random key once, keeps it in the data folder, and every process and the gateway use it.
"""
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

import jwt

from mage_ai.settings import secret_generation
from mage_ai.settings.secret_generation import jwt_secret, jwt_secret_path

PROCESS = (
    'from mage_ai.settings.secret_generation import jwt_secret; print(jwt_secret())'
)


class JwtSecretTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        environment = {k: v for k, v in os.environ.items() if k != 'JWT_SECRET'}
        environment['MAGE_DATA_DIR'] = self.folder.name
        patcher = patch.dict(os.environ, environment, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        secret_generation.stored_jwt_secret.cache_clear()
        self.addCleanup(secret_generation.stored_jwt_secret.cache_clear)

    def test_without_jwt_secret_the_key_is_random_and_kept_in_the_data_folder(self):
        key = jwt_secret()
        self.assertNotEqual(key, 'materia')
        self.assertEqual(len(key), 64)
        path = os.path.join(self.folder.name, 'secrets', 'jwt_secret')
        self.assertEqual(jwt_secret_path(), path)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), key)
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)

    def test_a_restarted_server_signs_with_the_same_key(self):
        key = jwt_secret()
        secret_generation.stored_jwt_secret.cache_clear()
        self.assertEqual(jwt_secret(), key)

    def test_processes_that_start_together_get_one_key(self):
        processes = [
            subprocess.Popen([sys.executable, '-c', PROCESS], stdout=subprocess.PIPE,
                             text=True, env=os.environ.copy())
            for _ in range(6)
        ]
        keys = {process.communicate(timeout=120)[0].strip() for process in processes}
        self.assertEqual(len(keys), 1, keys)
        self.assertEqual(keys, {jwt_secret()})
        self.assertEqual(os.listdir(os.path.join(self.folder.name, 'secrets')), ['jwt_secret'])

    def test_the_default_data_folder_is_the_home_folders(self):
        del os.environ['MAGE_DATA_DIR']
        with patch('mage_ai.settings.repo.DEFAULT_MAGE_DATA_DIR', os.path.join('~', '.mage_data')):
            self.assertEqual(jwt_secret_path(), os.path.join(
                os.path.expanduser('~'), '.mage_data', 'secrets', 'jwt_secret'))

    def test_jwt_secret_wins_and_writes_nothing(self):
        with patch.dict(os.environ, JWT_SECRET='from-a-secret-store'):
            self.assertEqual(jwt_secret(), 'from-a-secret-store')
        self.assertFalse(os.path.exists(os.path.join(self.folder.name, 'secrets')))

    def test_a_cookie_signed_with_the_old_public_key_does_not_decode(self):
        from mage_ai.authentication.oauth2 import decode_token, encode_token

        expires = datetime.now() + timedelta(days=3650)
        forged = jwt.encode({'expires': expires.timestamp(), 'token': 'a-token'}, 'materia',
                            algorithm='HS256')
        with self.assertRaises(jwt.InvalidSignatureError):
            decode_token(forged)
        self.assertEqual(decode_token(encode_token('a-token', expires))['token'], 'a-token')

    def test_the_gateway_gets_the_key(self):
        from mage_ai.server import gateway

        with patch.object(gateway, 'metadata_url', return_value='postgresql://db/mage'):
            _, environment = gateway.shadow_settings()
        self.assertEqual(environment['JWT_SECRET'], jwt_secret())


class NoHardLinksTest(JwtSecretTest):
    """
    A data folder on a file system without hard links (an SMB share such as Azure Files, a
    FAT disk): os.link raised "Operation not permitted", and a server with sign-in on and no
    JWT_SECRET could sign no one in (L-218, reproduced on a FAT loop mount).
    """

    def setUp(self):
        super().setUp()
        patcher = patch.object(
            os, 'link', side_effect=PermissionError(1, 'Operation not permitted'))
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_processes_that_start_together_get_one_key(self):
        # The subprocesses do not see the patch; the threads below take its place.
        pass

    def test_threads_that_start_together_get_one_key(self):
        from concurrent.futures import ThreadPoolExecutor

        def fresh_key(_):
            return secret_generation._stored_jwt_secret(jwt_secret_path())

        with ThreadPoolExecutor(8) as pool:
            keys = set(pool.map(fresh_key, range(16)))
        self.assertEqual(len(keys), 1, keys)
        self.assertEqual(os.listdir(os.path.join(self.folder.name, 'secrets')), ['jwt_secret'])

    def test_a_reader_waits_for_a_key_being_written(self):
        path = jwt_secret_path()
        os.makedirs(os.path.dirname(path))
        open(path, 'w').close()

        def write_later(*_):
            with open(path, 'w', encoding='utf-8') as file:
                file.write('k' * 64)

        with patch.object(secret_generation.time, 'sleep', side_effect=write_later):
            self.assertEqual(jwt_secret(), 'k' * 64)
