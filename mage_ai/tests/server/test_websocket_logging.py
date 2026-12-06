import logging
import unittest
from unittest.mock import Mock

from mage_ai.server.websocket_server import WebSocketServer

LOGGER = 'mage_ai.server.websocket_server'


class MessageLoggingTest(unittest.TestCase):
    """Each line a block printed in the editor was copied into the server's log at INFO
    (300,000 printed lines made 20 MB), with whatever data it showed (I-881)."""

    def setUp(self):
        WebSocketServer.clients = {Mock()}
        WebSocketServer.running_executions_mapping = dict(m=dict(block_uuid='load'))

    def tearDown(self):
        WebSocketServer.clients = set()
        WebSocketServer.running_executions_mapping = dict()
        WebSocketServer.running_blocks = dict()

    def send(self):
        WebSocketServer.send_message(dict(
            data=['customer 4411 card 4111-1111', ''], msg_id='m', msg_type='stream',
            type='text/plain'))

    def test_info_says_what_was_sent_not_what_it_held(self):
        with self.assertLogs(LOGGER, level='INFO') as logs:
            self.send()
        text = '\n'.join(logs.output)
        self.assertIn('[load] Sending message for m to 1 client(s): stream, 2 items', text)
        self.assertNotIn('4111', text)

    def test_debug_has_the_whole_message(self):
        logger = logging.getLogger(LOGGER)
        level = logger.level
        logger.setLevel(logging.DEBUG)
        try:
            with self.assertLogs(LOGGER, level='DEBUG') as logs:
                self.send()
        finally:
            logger.setLevel(level)
        self.assertIn('4111', '\n'.join(logs.output))
