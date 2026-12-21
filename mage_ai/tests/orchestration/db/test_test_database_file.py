"""
The test runs' metadata database: test.db in the working directory, unless MAGE_TEST_DB
names another file. Unit and integration tests both ran from the repository's root and
shared test.db: one run's setup emptied the other's database, and a block run of the
integration run restarted its worker every two seconds for good.
"""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


def url_in_a_new_process(**env) -> str:
    result = subprocess.run(
        [sys.executable, '-c',
         'from mage_ai.orchestration.db import db_connection_url; print(db_connection_url)'],
        cwd=ROOT, capture_output=True, text=True, timeout=120,
        env={**os.environ, 'ENV': 'test_mage', 'PYTHONPATH': str(ROOT), **env},
    )
    assert result.returncode == 0, result.stderr[-2000:]
    return result.stdout.strip().splitlines()[-1]


class TestDatabaseFileTest(unittest.TestCase):
    def test_a_run_can_name_its_own_file(self):
        path = os.path.join(tempfile.mkdtemp(), 'integration.db')
        self.assertEqual(url_in_a_new_process(MAGE_TEST_DB=path), f'sqlite:///{path}')

    def test_test_db_in_the_working_directory_by_default(self):
        env = {k: v for k, v in os.environ.items() if k != 'MAGE_TEST_DB'}
        env.pop('PYTEST_XDIST_WORKER', None)
        result = subprocess.run(
            [sys.executable, '-c',
             'from mage_ai.orchestration.db import db_connection_url; '
             'print(db_connection_url)'],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
            env={**env, 'ENV': 'test_mage', 'PYTHONPATH': str(ROOT)},
        )
        self.assertEqual(result.stdout.strip().splitlines()[-1],
                         f'sqlite:///{ROOT / "test.db"}', result.stderr[-2000:])

    def test_the_integration_tests_use_a_file_of_their_own(self):
        conftest = (ROOT / 'integration_tests' / 'conftest.py').read_text(encoding='utf-8')
        # Set before mage_ai is imported, as ENV is.
        self.assertLess(conftest.index("os.environ['MAGE_TEST_DB'] = "),
                        conftest.index('\nfrom integration_tests'))
        # One file per xdist worker, which inherits the controller's environment.
        self.assertIn("f\"test{os.getenv('PYTEST_XDIST_WORKER', '')}.db\"", conftest)
