"""
A server started on every interface, as in a container, makes its owner with the password
"admin" unless DEFAULT_OWNER_PASSWORD names another (0.9.8 made a random one there), and
logs at the start that the owner still has it.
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

    def test_a_server_in_a_container_makes_its_owner_with_admin(self):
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
        self.assertTrue(self._sign_in('admin'), open(self.log).read()[-3000:])
        self.assertIn('still has the default password', open(self.log).read())
