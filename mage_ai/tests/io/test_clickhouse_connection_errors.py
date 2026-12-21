"""
A ClickHouse profile with the wrong port or interface (CH-6). clickhouse-connect said
"Max retries exceeded ... Connection refused" or "SSL: WRONG_VERSION_NUMBER", without the
setting to change; the error now names it. Its class stays clickhouse-connect's.
"""
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from clickhouse_connect.driver.exceptions import OperationalError

from mage_ai.io.clickhouse import ClickHouse


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


class PlainHttp(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()

    do_POST = do_GET

    def log_message(self, *args):
        pass


class ConnectionErrorsTest(unittest.TestCase):
    def connect(self, port, **settings):
        with self.assertRaises(OperationalError) as caught:
            ClickHouse(host='127.0.0.1', port=port, username='u', password='p',
                       connect_timeout=5, **settings)
        return str(caught.exception)

    def test_nothing_on_the_port_names_the_http_ports(self):
        port = free_port()
        message = self.connect(port)
        self.assertIn(f'Nothing answers on 127.0.0.1:{port}', message)
        self.assertIn('8123', message)
        self.assertIn('9000', message)
        self.assertIn('Connection refused', message)

    def test_https_to_a_plain_http_port_names_the_interface(self):
        server = HTTPServer(('127.0.0.1', 0), PlainHttp)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        message = self.connect(server.server_port, interface='https')
        self.assertIn('CLICKHOUSE_INTERFACE', message)
        self.assertIn('plain HTTP', message)

    def test_an_unknown_host_says_so(self):
        with self.assertRaises(OperationalError) as caught:
            ClickHouse(host='no-such-host.invalid', port=8123, username='u', password='p',
                       connect_timeout=5)
        self.assertIn('no-such-host.invalid is not a known host', str(caught.exception))


class HintTest(unittest.TestCase):
    def test_openssl_words_for_an_answer_that_is_not_tls(self):
        from mage_ai.io.clickhouse import connection_hint

        settings = dict(host='h', port=8123, interface='https')
        for words in ("SSLError(1, '[SSL: WRONG_VERSION_NUMBER] wrong version number')",
                      # OpenSSL 3 on Linux (CI's runners).
                      "SSLError(1, '[SSL] record layer failure (_ssl.c:1011)')"):
            with self.subTest(words=words):
                self.assertIn('CLICKHOUSE_INTERFACE', connection_hint(words, settings))
        # A certificate that fails its check is not this mistake.
        self.assertIsNone(connection_hint(
            "SSLError(1, '[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed')",
            settings))
