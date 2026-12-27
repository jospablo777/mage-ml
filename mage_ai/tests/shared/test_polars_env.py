"""Polars reads a few row groups ahead, not 512 (F-19)."""
import os
import subprocess
import sys
from unittest import TestCase
from unittest.mock import patch

from mage_ai.shared.polars_env import READ_AHEAD, limit_read_ahead


class ReadAheadTest(TestCase):
    def value(self, **env):
        with patch.dict(os.environ, env):
            if READ_AHEAD not in env:
                os.environ.pop(READ_AHEAD, None)
            limit_read_ahead()
            return os.environ[READ_AHEAD]

    def test_twice_the_threads_and_never_too_few(self):
        self.assertEqual(self.value(POLARS_MAX_THREADS='20'), '40')
        self.assertEqual(self.value(POLARS_MAX_THREADS='2'), '16')

    def test_the_users_value_stays(self):
        self.assertEqual(self.value(**{READ_AHEAD: '512'}), '512')

    def test_it_is_set_before_a_block_runs(self):
        env = {k: v for k, v in os.environ.items() if k != READ_AHEAD}
        shown = subprocess.run(
            [sys.executable, '-c', f'import mage_ai, os; print(os.environ["{READ_AHEAD}"])'],
            env=env, capture_output=True, text=True, check=True)
        self.assertGreaterEqual(int(shown.stdout), 16)
