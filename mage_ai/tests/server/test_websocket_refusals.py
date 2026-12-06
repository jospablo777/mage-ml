"""
A message the kernel websocket cannot take is answered to its sender and the connection stays
open. An exception in on_message closed the connection without a word: Run on a pipeline
renamed or deleted in another tab did nothing at all (I-893).
"""
import json
import unittest
from unittest.mock import AsyncMock, Mock, patch

from mage_ai.data_preparation.models.errors import PipelineNotFoundError
from mage_ai.server.websocket_server import WebSocketServer


class RefusalTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = WebSocketServer.__new__(WebSocketServer)
        self.client.write_message = Mock()
        WebSocketServer.clients = set()

    def tearDown(self):
        WebSocketServer.clients = set()
        WebSocketServer.running_blocks = dict()

    def sent(self):
        return [json.loads(call.args[0]) for call in self.client.write_message.call_args_list]

    async def receive(self, message, error=None):
        handle = AsyncMock(side_effect=error)
        with patch.object(WebSocketServer, '_WebSocketServer__on_message', handle):
            await self.client.on_message(message)
        return handle

    async def test_a_message_that_is_not_an_object_is_dropped_without_closing(self):
        for raw in ('{not json', '[1, 2]', '"text"', 'null', '7'):
            with self.subTest(raw=raw):
                handle = await self.receive(raw)
                handle.assert_not_called()
        self.assertEqual(self.sent(), [])

    async def test_a_block_run_of_a_missing_pipeline_says_so_in_the_block(self):
        message = dict(code='1', pipeline_uuid='gone', type='data_loader', uuid='load')
        await self.receive(json.dumps(message), PipelineNotFoundError('Pipeline gone does not '
                                                                      'exist.'))
        error, idle = self.sent()
        self.assertEqual(error['uuid'], 'load')
        self.assertEqual(error['block_type'], 'data_loader')
        self.assertIn('Pipeline gone does not exist.', ''.join(error['data']))
        self.assertIn('renamed or deleted', ''.join(error['data']))
        self.assertEqual(idle['uuid'], 'load')
        self.assertEqual(idle['execution_state'], 'idle')
        self.assertEqual(error['msg_id'], idle['msg_id'])

    async def test_a_pipeline_run_that_fails_says_so_in_the_run_log(self):
        message = dict(execute_pipeline=True, pipeline_uuid='p')
        await self.receive(json.dumps(message), TypeError('bad field'))
        (answer,) = self.sent()
        self.assertEqual(answer['msg_type'], 'stream_pipeline')
        self.assertEqual(answer['pipeline_uuid'], 'p')
        self.assertEqual(answer['execution_state'], 'idle')
        self.assertIn('TypeError: bad field', answer['data'])

    async def test_a_failure_goes_to_the_sender_only_and_to_the_log(self):
        other = Mock()
        WebSocketServer.clients = {other, self.client}
        with self.assertLogs('mage_ai.server.websocket_server', level='ERROR') as logs:
            await self.receive(json.dumps(dict(code=5, uuid='b')), TypeError('expected string'))
        other.write_message.assert_not_called()
        self.assertEqual(len(self.sent()), 2)
        self.assertIn('Traceback', '\n'.join(logs.output))
        self.assertEqual(WebSocketServer.running_blocks, dict())
