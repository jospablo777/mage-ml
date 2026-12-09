import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path
from unittest.mock import MagicMock, patch

from mage_ai.server import gateway, listen

REPO_ROOT = Path(__file__).resolve().parents[3]
CONTAINER_ENV = (listen.ADDRESS_ENV_VAR, listen.CONTAINER_ENV_VAR, 'KUBERNETES_SERVICE_HOST')


def outside_container():
    environment = {name: value for name, value in os.environ.items()
                   if name not in CONTAINER_ENV}
    return (
        patch.dict(os.environ, environment, clear=True),
        patch.object(listen, 'CONTAINER_MARKERS', ()),
    )


def network_address():
    """An address of this machine other than loopback; connecting a UDP socket sends nothing."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.connect(('192.0.2.1', 9))
        except OSError:
            return None
        address = probe.getsockname()[0]
    return None if address.startswith('127.') or address == '0.0.0.0' else address


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class ListenHostTest(unittest.TestCase):
    def resolve(self, host=None, **environment):
        environ, markers = outside_container()
        with environ, markers, patch.dict(os.environ, environment):
            return listen.listen_host(host)

    def test_without_a_host_the_server_answers_this_machine_only(self):
        self.assertEqual(self.resolve(), 'localhost')

    def test_a_given_host_is_used(self):
        self.assertEqual(self.resolve('0.0.0.0'), '0.0.0.0')
        self.assertEqual(self.resolve('localhost', MAGE_CONTAINER='1'), 'localhost')

    def test_the_environment_sets_the_default(self):
        self.assertEqual(self.resolve(MAGE_LISTEN_ADDRESS='10.1.2.3'), '10.1.2.3')
        self.assertEqual(self.resolve('localhost', MAGE_LISTEN_ADDRESS='10.1.2.3'), 'localhost')

    def test_in_a_container_the_server_answers_every_interface(self):
        self.assertEqual(self.resolve(MAGE_CONTAINER='1'), listen.EVERY_INTERFACE)
        self.assertEqual(self.resolve(KUBERNETES_SERVICE_HOST='10.0.0.1'),
                         listen.EVERY_INTERFACE)
        with tempfile.NamedTemporaryFile() as marker:
            environ, _ = outside_container()
            with environ, patch.object(listen, 'CONTAINER_MARKERS', (marker.name,)):
                self.assertEqual(listen.listen_host(), listen.EVERY_INTERFACE)

    def test_the_start_message_says_how_to_answer_other_machines(self):
        self.assertIn('--host 0.0.0.0', listen.reach_message('localhost', 6789))
        self.assertIn('every network interface', listen.reach_message('', 6789))


class GatewayListenTest(unittest.TestCase):
    def listen_argument(self, host):
        with patch.object(gateway, 'engine_path', return_value='mage-service'), \
                patch.object(gateway, 'shadow_settings', return_value=([], {})), \
                patch.object(gateway.subprocess, 'Popen') as popen, \
                patch.object(gateway.socket, 'create_connection', MagicMock()), \
                patch.object(gateway.atexit, 'register'):
            popen.return_value.poll.return_value = None
            gateway.start(host, 6789, 16789)
        command = popen.call_args.args[0]
        return command[command.index('--listen') + 1]

    def test_localhost_is_this_machine_only(self):
        self.assertEqual(self.listen_argument('localhost'), '127.0.0.1:6789')

    def test_no_host_is_every_interface(self):
        self.assertEqual(self.listen_argument(''), '0.0.0.0:6789')
        self.assertEqual(self.listen_argument('0.0.0.0'), '0.0.0.0:6789')


class StartedServerTest(unittest.TestCase):
    def test_mage_start_refuses_connections_from_the_network(self):
        address = network_address()
        if address is None:
            self.skipTest('this machine has no network address besides loopback')
        if any(Path(marker).exists() for marker in listen.CONTAINER_MARKERS):
            self.skipTest('in a container the server answers every interface by design')
        port = free_port()
        with tempfile.TemporaryDirectory(prefix='mage-listen-') as folder:
            project = Path(folder) / 'shop'
            environment = {name: value for name, value in os.environ.items()
                           if name not in (*CONTAINER_ENV, 'ENV')}
            environment.update(
                DISABLE_AUTO_BROWSER_OPEN='1',
                MAGE_DATA_DIR=str(Path(folder) / 'data'),
                MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{folder}/mage.db',
            )
            main = str(REPO_ROOT / 'mage_ai' / 'cli' / 'main.py')
            subprocess.run([sys.executable, main, 'init', str(project)], env=environment,
                           check=True, capture_output=True, timeout=120)
            log = Path(folder) / 'server.log'
            with log.open('w') as output:
                server = subprocess.Popen(
                    [sys.executable, main, 'start', str(project), '--port', str(port)],
                    env=environment, stdout=output, stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            try:
                self.wait_for_status(port, server, log)
                with self.assertRaises(OSError, msg=f'{address}:{port} answered'):
                    socket.create_connection((address, port), timeout=2).close()
                self.assertIn('answers on this machine only', log.read_text())
            finally:
                os.killpg(server.pid, signal.SIGTERM)
                try:
                    server.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    os.killpg(server.pid, signal.SIGKILL)
                    server.wait()

    def wait_for_status(self, port, server, log):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if server.poll() is not None:
                self.fail(f'the server exited with {server.returncode}:\n{log.read_text()}')
            try:
                urllib.request.urlopen(f'http://127.0.0.1:{port}/api/status', timeout=2)
                return
            except OSError:
                time.sleep(1)
        self.fail(f'the server did not answer on 127.0.0.1:{port} in 120 s:\n'
                  f'{log.read_text()[-3000:]}')
