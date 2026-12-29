"""The libraries a `mage run` loads before its first block (run_libraries.py, F-49)."""
import os
import time
from contextlib import redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from mage_ai.data_preparation.models.constants import BlockLanguage
from mage_ai.orchestration import run_libraries


def block(code, language=BlockLanguage.PYTHON, worker=None):
    return SimpleNamespace(content=code, language=language,
                           _pipeline_environment=lambda: worker)


class LibrariesTest(TestCase):
    def test_the_libraries_of_the_code_and_those_that_store_its_tables(self):
        found = run_libraries.libraries_of([
            block('import polars as pl\nimport json'),
            block('def f():\n    from duckdb import connect\n'),
            block('# import scipy\nimport polars_ds\n'),
            block('import sklearn', language=BlockLanguage.R),
            block('import sklearn', worker=object()),
        ])
        self.assertEqual(found, ['polars', 'pandas', 'pyarrow', 'duckdb'])

    def test_a_block_that_sets_the_environment_loads_its_libraries_itself(self):
        # POLARS_MAX_THREADS is read when Polars loads.
        for line in ("os.environ['POLARS_MAX_THREADS'] = '4'", 'os.environ.update(X="1")',
                     "os.environ.setdefault('X', '1')", 'load_dotenv()'):
            code = f'import os\n{line}\nimport polars as pl'
            self.assertEqual(
                run_libraries.libraries_of([block('import pandas'), block(code)]), [], line)
        read = "import os, json\nimport pandas\nKEY = os.environ['KEY']\nx = os.environ['A'] == 1"
        self.assertEqual(run_libraries.libraries_of([block(read)]), ['pandas', 'pyarrow'])

    def load(self, importer, code='import numpy'):
        self.out = StringIO()
        with redirect_stdout(self.out), \
                patch.object(run_libraries.importlib, 'import_module', side_effect=importer), \
                patch.object(run_libraries, 'NOTICE_SECONDS', 0.05):
            run_libraries.load_libraries(self.pipeline, [block(code)])
        return self.out.getvalue()

    pipeline = SimpleNamespace(env={'MAGE_TEST_LOADED': 'yes'}, repo_path=None)

    def test_it_loads_with_the_variables_of_the_pipeline(self):
        seen = []
        text = self.load(lambda name: seen.append((name, os.environ.get('MAGE_TEST_LOADED'))))
        self.assertEqual(seen, [('numpy', 'yes')])
        self.assertNotIn('MAGE_TEST_LOADED', os.environ)
        self.assertEqual(text, '')

    def test_a_slow_load_says_what_the_run_waits_for(self):
        def load_until_the_notice(name):
            # Not a fixed time: on a busy machine 0.2 s came out as 0.3.
            deadline = time.monotonic() + 30
            while 'Loading' not in self.out.getvalue() and time.monotonic() < deadline:
                time.sleep(0.01)

        text = self.load(load_until_the_notice)
        self.assertIn('Loading numpy. This is slow only the first time', text)
        self.assertRegex(text, r'Loaded the libraries in \d+\.\d s\.')

    def test_a_library_that_does_not_load_is_left_to_its_block(self):
        self.assertEqual(self.load(ImportError('broken')), '')
