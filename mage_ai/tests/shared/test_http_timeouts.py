"""
Every HTTP call MageML makes with requests has a timeout (I-925): notifications (Slack,
Teams, Discord, Google Chat, Telegram, Opsgenie), a block run's status callback and metadata
endpoints had none, and a server that accepted the connection and never answered held the
calling thread forever.
"""
import ast
import socket
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

ROOT = Path(__file__).resolve().parents[2]
METHODS = ('get', 'post', 'put', 'patch', 'delete', 'request', 'head')


class HttpTimeoutsTest(unittest.TestCase):
    def test_every_requests_call_has_a_timeout(self):
        missing = []
        for path in ROOT.rglob('*.py'):
            if 'tests' in path.parts or 'templates' in path.parts:
                continue
            try:
                tree = ast.parse(path.read_text(encoding='utf-8'))
            except SyntaxError:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and \
                        isinstance(node.func.value, ast.Name) and \
                        node.func.value.id == 'requests' and node.func.attr in METHODS and \
                        not any(k.arg in ('timeout', None) for k in node.keywords):
                    missing.append(f'{path.relative_to(ROOT.parent)}:{node.lineno}')
        self.assertEqual(missing, [])

    def test_a_webhook_that_never_answers_times_out(self):
        from mage_ai.services.slack import slack
        from mage_ai.services.slack.config import SlackConfig

        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        stop = threading.Event()

        def accept():
            connection, _ = listener.accept()
            stop.wait(10)
            connection.close()

        threading.Thread(target=accept, daemon=True).start()
        self.addCleanup(listener.close)
        self.addCleanup(stop.set)
        config = SlackConfig(webhook_url=f'http://127.0.0.1:{listener.getsockname()[1]}/hook')
        with patch.object(slack, 'HTTP_TIMEOUT_SECONDS', 1), \
                self.assertRaises(requests.exceptions.Timeout):
            slack.send_slack_message(config, 'hello')
