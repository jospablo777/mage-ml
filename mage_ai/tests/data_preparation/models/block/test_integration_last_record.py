import os
import tempfile

from mage_ai.data_preparation.models.block.integration import last_record_line
from mage_ai.tests.base_test import TestCase


class LastRecordLineTest(TestCase):
    """The last RECORD line of a batch's output, which the next batch continues after."""

    def write(self, text: str) -> str:
        handle, path = tempfile.mkstemp()
        self.addCleanup(os.remove, path)
        with os.fdopen(handle, 'w') as file:
            file.write(text)
        return path

    def test_the_last_record_before_states_and_logs(self):
        last = '{"type": "RECORD", "stream": "s", "record": {"id": 2, "n": 1234567890123456.78}}'
        path = self.write(
            '{"type": "SCHEMA", "stream": "s"}\n'
            '{"type": "RECORD", "stream": "s", "record": {"id": 1}}\n'
            + last + '\n'
            '{"type": "STATE", "value": {}}\n'
        )
        self.assertEqual(last_record_line(path), last)

    def test_a_line_longer_than_a_chunk(self):
        record = '{"type": "RECORD", "stream": "s", "record": {"v": "' + 'x' * 300 + '"}}'
        path = self.write('{"type": "RECORD", "stream": "s", "record": {"v": "a"}}\n'
                          + record + '\n' + '{"type": "STATE", "value": {}}\n')
        self.assertEqual(last_record_line(path, chunk=64), record)

    def test_no_record(self):
        self.assertIsNone(last_record_line(self.write('{"type": "STATE", "value": {}}\n')))
        self.assertIsNone(last_record_line(self.write('')))
        self.assertIsNone(last_record_line('/nonexistent/campaign/batch'))
