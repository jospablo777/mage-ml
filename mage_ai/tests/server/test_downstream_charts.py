"""websocket_server.downstream_chart_messages: the charts run after their block in the
notebook get their upstream blocks, which bring them the upstream outputs (df_1)."""
import unittest
from types import SimpleNamespace

from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.server.websocket_server import downstream_chart_messages


def child(uuid, block_type, upstream):
    return SimpleNamespace(
        uuid=uuid, type=block_type, upstream_block_uuids=upstream,
        file=SimpleNamespace(content=lambda: f'# code of {uuid}'),
    )


class DownstreamChartsTest(unittest.TestCase):
    def test_each_chart_after_a_block_runs_with_its_upstream_blocks(self):
        block = SimpleNamespace(downstream_blocks=[
            child('revenue_chart', BlockType.CHART, ['load', 'regions']),
            child('clean', BlockType.TRANSFORMER, ['load']),
        ])
        messages = downstream_chart_messages(
            block, dict(api_key='key', token='token'), 'sales')
        self.assertEqual(messages, [dict(
            api_key='key', code='# code of revenue_chart', pipeline_uuid='sales',
            token='token', type=BlockType.CHART, upstream_blocks=['load', 'regions'],
            uuid='revenue_chart',
        )])
