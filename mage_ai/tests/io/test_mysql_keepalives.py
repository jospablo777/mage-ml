"""
mysql-connector's connections probe a server that stopped answering. With the server's
container taken off its network while a load waited for its answer, the load was still
waiting 1,200 s later; with keepalives it fails after about 17 minutes (Linux campaign).
"""
import socket
import unittest
from types import SimpleNamespace

from mage_ai.io.mysql import KEEPALIVE_IDLE_SECONDS, keep_alive


class MySQLKeepalivesTest(unittest.TestCase):
    def test_the_connector_s_socket_probes_after_the_idle_time(self):
        server = socket.create_server(('127.0.0.1', 0))
        self.addCleanup(server.close)
        left = socket.create_connection(server.getsockname())
        self.addCleanup(left.close)
        keep_alive(SimpleNamespace(_socket=SimpleNamespace(sock=left)))
        # Any nonzero value is on: macOS gives 8, Linux 1.
        self.assertTrue(left.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
        option = getattr(socket, 'TCP_KEEPIDLE', None) or socket.TCP_KEEPALIVE
        self.assertEqual(left.getsockopt(socket.IPPROTO_TCP, option), KEEPALIVE_IDLE_SECONDS)

    def test_a_connection_without_a_reachable_socket_is_left_alone(self):
        keep_alive(SimpleNamespace())
        keep_alive(SimpleNamespace(_socket=None))
