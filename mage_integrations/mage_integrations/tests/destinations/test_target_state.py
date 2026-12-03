import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock

from mage_integrations.destinations.clickhouse.target_clickhouse.target import (
    TargetClickhouse,
)


class TargetStateTests(unittest.TestCase):
    def test_the_state_is_written_without_logging_the_config(self):
        """Each drain logged the whole config, with the password in its connection URL
        (I-662): ClickHouse, OpenSearch, MongoDB, Salesforce and Elasticsearch."""
        with tempfile.TemporaryDirectory() as folder:
            state_path = os.path.join(folder, 'state.json')
            logger = MagicMock()
            target = TargetClickhouse(
                config=dict(sqlalchemy_url='clickhouse+http://u:secret-pw@h:8123/db',
                            state_path=state_path),
                logger=logger, validate_config=False)
            target._write_state_message({'bookmarks': {'s': {'id': 1}}})
            with open(state_path) as f:
                self.assertEqual(json.loads(f.read()), {'bookmarks': {'s': {'id': 1}}})
        logged = ' '.join(str(call) for call in logger.mock_calls)
        self.assertNotIn('secret-pw', logged)


class ClickhouseTypeTests(unittest.TestCase):
    def test_a_column_typed_by_any_of_keeps_its_nulls(self):
        """It was a String that was not Nullable: its nulls became '' (I-673)."""
        from mage_integrations.destinations.clickhouse.target_clickhouse.sinks import (
            ClickhouseConnector,
        )

        sql_type = ClickhouseConnector.to_sql_type(None, {'anyOf': [
            {'type': 'string', 'format': 'date-time'}, {'type': 'null'}]})
        self.assertEqual(str(sql_type), "Nullable(DateTime64(6, 'UTC'))")
        self.assertEqual(str(ClickhouseConnector.to_sql_type(None, {})), 'String')
