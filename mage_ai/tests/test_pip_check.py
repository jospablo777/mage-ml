"""scripts/pip_check.py: `uv pip check`, where the only problem it accepts is the orjson
the lock leaves out on purpose (L-042), and only when meteorjson's shim stands in for it."""
import importlib.util
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    'pip_check', Path(__file__).resolve().parents[2] / 'scripts' / 'pip_check.py',
)
pip_check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pip_check)

# uv 0.12.6's output for the campaign environment on 2026-12-12.
WITHOUT_ORJSON = (
    'Checked 517 packages in 9ms\n'
    'Found 3 incompatibilities\n'
    'The package `trino` requires `orjson>=3.11.0 ; '
    "platform_python_implementation != 'PyPy'`, but it's not installed\n"
    "The package `chromadb` requires `orjson>=3.9.12`, but it's not installed\n"
    "The package `shiny` requires `orjson>=3.10.7`, but it's not installed\n"
)


class PipCheckTest(unittest.TestCase):
    def test_a_clean_environment_passes(self):
        self.assertEqual(pip_check.problems('Checked 517 packages in 9ms\n', True), [])

    def test_missing_orjson_passes_behind_the_shim(self):
        self.assertEqual(pip_check.problems(WITHOUT_ORJSON, True), [])

    def test_missing_orjson_fails_without_the_shim(self):
        self.assertEqual(len(pip_check.problems(WITHOUT_ORJSON, False)), 3)

    def test_any_other_problem_fails(self):
        output = WITHOUT_ORJSON + (
            'The package `shiny` requires `starlette>=0.40`, but `0.30.0` is installed\n'
            'The package `trino` requires `requests`, but it\'s not installed\n'
        )
        self.assertEqual(pip_check.problems(output, True), [
            'The package `shiny` requires `starlette>=0.40`, but `0.30.0` is installed',
            'The package `trino` requires `requests`, but it\'s not installed',
        ])

    def test_an_orjson_version_conflict_fails(self):
        output = 'The package `shiny` requires `orjson>=3.10.7`, but `3.9.0` is installed\n'
        self.assertEqual(len(pip_check.problems(output, True)), 1)
