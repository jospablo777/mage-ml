"""
The labels of kernel executions (which block a msg_id ran) are kept for the newest runs only:
the map grew with every run for the server's life (I-898).
"""
import unittest
from unittest.mock import patch

from mage_ai.server import websocket_server
from mage_ai.server.websocket_server import WebSocketServer


class ExecutionLabelsTest(unittest.TestCase):
    def setUp(self):
        WebSocketServer.running_executions_mapping = dict()
        WebSocketServer.running_blocks = dict()
        WebSocketServer.sent_runs = dict()

    def tearDown(self):
        self.setUp()

    def test_the_oldest_labels_go_past_the_limit(self):
        with patch.object(websocket_server, 'MAX_EXECUTIONS_KEPT', 100):
            for i in range(150):
                WebSocketServer.remember_execution(f'm{i}', dict(block_uuid=f'b{i}'))
        mapping = WebSocketServer.running_executions_mapping
        self.assertEqual(len(mapping), 100)
        self.assertNotIn('m49', mapping)
        self.assertEqual(mapping['m149'], dict(block_uuid='b149'))

    def test_a_run_still_going_keeps_its_label(self):
        with patch.object(websocket_server, 'MAX_EXECUTIONS_KEPT', 10):
            WebSocketServer.remember_execution('long', dict(block_uuid='slow'))
            WebSocketServer.running_blocks['long'] = dict(uuid='slow')
            for i in range(20):
                WebSocketServer.remember_execution(f'm{i}', dict(block_uuid=f'b{i}'))
            self.assertEqual(
                WebSocketServer.running_executions_mapping['long'], dict(block_uuid='slow'))
            # Once it ends, the next run trims back to the limit.
            WebSocketServer.running_blocks.pop('long')
            WebSocketServer.remember_execution('m20', dict(block_uuid='b20'))
        self.assertNotIn('long', WebSocketServer.running_executions_mapping)
        self.assertEqual(len(WebSocketServer.running_executions_mapping), 10)
