"""
The Trino client without a server: which failed appends are made again (L-223).
"""
import unittest


class IcebergCommitRetryTest(unittest.TestCase):
    """L-223: an append that lost an Iceberg commit is made again; nothing else is."""

    def error(self, name, message):
        error = Exception(message)
        error.error_name = name
        return error

    def runs(self, failures):
        from unittest.mock import patch

        from mage_ai.io import trino as trino_module

        calls = []

        def run(statement):
            calls.append(statement)
            if failures:
                raise failures.pop(0)

        with patch.object(trino_module.time, 'sleep'):
            trino_module._insert(run, 'INSERT INTO t VALUES (1)')
        return calls

    def test_a_lost_commit_is_made_again(self):
        lost = self.error('ICEBERG_COMMIT_ERROR', 'Failed to commit the transaction during '
                          'insert: Failed to update table due to concurrent updates')
        self.assertEqual(len(self.runs([lost, lost])), 3)

    def test_a_commit_of_unknown_outcome_is_not_made_again(self):
        unknown = self.error('ICEBERG_COMMIT_ERROR', 'Commit status unknown')
        with self.assertRaisesRegex(Exception, 'unknown'):
            self.runs([unknown])

    def test_other_errors_are_not_retried(self):
        with self.assertRaisesRegex(Exception, 'syntax'):
            self.runs([self.error('SYNTAX_ERROR', 'syntax')])

    def test_the_tries_end(self):
        from mage_ai.io import trino as trino_module

        lost = self.error('ICEBERG_COMMIT_ERROR', 'Failed to update table due to concurrent '
                          'updates')
        with self.assertRaisesRegex(Exception, 'concurrent'):
            self.runs([lost] * trino_module.ICEBERG_COMMIT_TRIES)
