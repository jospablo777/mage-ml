"""A block's returned list is one output per element; a list of plain values says so (Q0)."""
import unittest
from unittest.mock import patch

import pandas as pd

from mage_ai.data_preparation.models.block import _warn_plain_list_outputs


class PlainListOutputsTest(unittest.TestCase):
    def said(self, outputs):
        with patch('builtins.print') as printed:
            _warn_plain_list_outputs(outputs)
        return ' '.join(str(c.args[0]) for c in printed.call_args_list if c.args)

    def test_a_list_of_records_is_said_to_be_split(self):
        self.assertIn('each is a separate output', self.said([{'a': 1}, {'a': 2}]))
        self.assertIn('list of 3 plain values', self.said([1, 2, 3]))

    def test_tables_and_single_values_say_nothing(self):
        frame = pd.DataFrame({'a': [1]})
        self.assertEqual(self.said([frame, frame]), '')
        self.assertEqual(self.said([{'a': 1}]), '')
        self.assertEqual(self.said([[1, 2], [3]]), '')


if __name__ == '__main__':
    unittest.main()
