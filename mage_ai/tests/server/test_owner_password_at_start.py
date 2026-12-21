"""
A server started on every interface makes its owner with a random password (L-290), as it
starts: main() replaced the listen address '' with 'localhost' for the URL it prints before
the owner was made, so 0.9.7 made the owner with "admin" in every container (L-295).
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
API_KEY = 'zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2'


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


@unittest.skipIf(sys.platform == 'win32', 'POSIX server start')
class OwnerPasswordAtStartTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.directory, True)
        self.port = _free_port()
        data = os.path.join(self.directory, 'data')
        env = dict(
            os.environ,
            DISABLE_AUTO_BROWSER_OPEN='1',
            DISABLE_USAGE_STATISTICS='1',
            MAGE_DATA_DIR=data,
            MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{os.path.join(self.directory, "m.db")}',
            REQUIRE_USER_AUTHENTICATION='1',
            # As in the MageML image: every interface, the address '' (listen.py).
            MAGE_CONTAINER='1',
            PYTHONPATH=ROOT,
        )
        for name in ('DEFAULT_OWNER_PASSWORD', 'MAGE_LISTEN_ADDRESS'):
            env.pop(name, None)
        self.log = os.path.join(self.directory, 'server.log')
        with open(self.log, 'w') as log:
            self.server = subprocess.Popen(
                [sys.executable, os.path.join(ROOT, 'mage_ai', 'cli', 'main.py'), 'start',
                 os.path.join(self.directory, 'project'), '--port', str(self.port)],
                cwd=self.directory, env=env, stdout=log, stderr=subprocess.STDOUT,
            )
        self.addCleanup(self._stop)
        self.password_file = os.path.join(data, 'secrets', 'initial_owner_password')

    def _stop(self):
        if self.server.poll() is None:
            self.server.terminate()
            try:
                self.server.wait(40)
            except subprocess.TimeoutExpired:
                self.server.kill()

    def _sign_in(self, password: str) -> int:
        request = urllib.request.Request(
            f'http://127.0.0.1:{self.port}/api/sessions', method='POST',
            headers={'Content-Type': 'application/json'},
            data=json.dumps(dict(api_key=API_KEY, session=dict(
                email='admin@admin.com', password=password))).encode(),
        )
        with urllib.request.urlopen(request, timeout=10) as answer:
            body = json.loads(answer.read())
        return 'session' in body and 'token' in (body.get('session') or {})

    def test_a_server_in_a_container_makes_its_owner_with_a_random_password(self):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            self.assertIsNone(self.server.poll(), open(self.log).read()[-3000:])
            try:
                with urllib.request.urlopen(
                        f'http://127.0.0.1:{self.port}/api/status', timeout=2):
                    break
            except (OSError, urllib.error.URLError):
                time.sleep(1)
        else:
            self.fail('The server did not start.')
        self.assertTrue(os.path.exists(self.password_file), open(self.log).read()[-3000:])
        with open(self.password_file, encoding='utf-8') as file:
            password = file.read().strip()
        self.assertIn('created with the password', open(self.log).read())
        self.assertFalse(self._sign_in('admin'))
        self.assertTrue(self._sign_in(password))
