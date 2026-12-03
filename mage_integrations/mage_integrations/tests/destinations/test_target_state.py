import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock

from mage_integrations.destinations.salesforce.target_salesforce.target import (
    TargetSalesforce,
)


class TargetStateTests(unittest.TestCase):
    def test_the_state_is_written_without_logging_the_config(self):
        """Each drain logged the whole config, with the password in its connection URL
        (I-662). The singer-sdk destinations left on Python: Salesforce's (ClickHouse,
        MongoDB, Elasticsearch and OpenSearch run on the engine)."""
        with tempfile.TemporaryDirectory() as folder:
            state_path = os.path.join(folder, 'state.json')
            logger = MagicMock()
            target = TargetSalesforce(
                config=dict(url='https://u:secret-pw@h:9200', state_path=state_path),
                logger=logger, validate_config=False)
            target._write_state_message({'bookmarks': {'s': {'id': 1}}})
            with open(state_path) as f:
                self.assertEqual(json.loads(f.read()), {'bookmarks': {'s': {'id': 1}}})
        logged = ' '.join(str(call) for call in logger.mock_calls)
        self.assertNotIn('secret-pw', logged)
