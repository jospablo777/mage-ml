import contextlib
import io
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.data_preparation.models.block.rust import build
from mage_ai.data_preparation.models.block.rust.build import progress_line
from mage_ai.tests.base_test import TestCase

# Finishes one crate, and the build script of another, then compiles without a word.
CARGO = """\
import json, sys, time
def done(package, kind):
    print(json.dumps({{'reason': 'compiler-artifact', 'package_id': package,
                      'target': {{'kind': [kind]}}}}), flush=True)
for name in ('polars v0.55.2', 'libduckdb-sys v1.20001.0', 'mage v0.1.0 (/project)'):
    print('   Compiling ' + name, file=sys.stderr, flush=True)
time.sleep(0.2)
registry = 'registry+https://github.com/rust-lang/crates.io-index#'
done(registry + 'polars@0.55.2', 'lib')
done(registry + 'libduckdb-sys@1.20001.0', 'custom-build')
done('path+file:///project/mage#0.1.0', 'lib')
time.sleep({seconds})
"""


class BuildTimeTest(TestCase):
    """DuckDB compiles for over 20 minutes on 4 cores and prints nothing: the build looked
    stuck, and at 30 minutes it ended in a TimeoutExpired traceback."""

    def cargo(self, seconds: float, limit: float):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        program = Path(folder.name) / 'cargo'
        script = Path(folder.name) / 'cargo.py'
        script.write_text(CARGO.format(seconds=seconds))
        # Through sh: a #! line cannot name a Python whose path has a space.
        program.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}"\n')
        program.chmod(0o755)
        prepared = SimpleNamespace(crate='block', workspace=SimpleNamespace(root=folder.name))
        output = io.StringIO()
        with patch.object(build, '_cargo', return_value=str(program)), \
                patch.object(build, '_environment', return_value=dict(os.environ)), \
                patch.object(build, 'BUILD_TIMEOUT_SECONDS', limit), \
                patch.object(build, 'QUIET_SECONDS', 0.5), \
                contextlib.redirect_stdout(output):
            try:
                return build._run_cargo_once(['build'], prepared, True), output.getvalue()
            except build.RustBuildError as error:
                return error, output.getvalue()

    def test_a_silent_build_says_what_it_still_compiles(self):
        result, output = self.cargo(seconds=2, limit=60)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout.count('compiler-artifact'), 3)
        quiet = [line for line in output.splitlines() if line.startswith('Still compiling')]
        self.assertTrue(quiet, output)
        self.assertIn('libduckdb-sys', quiet[-1])
        self.assertNotIn('polars', quiet[-1])
        self.assertNotIn('mage', quiet[-1])

    def test_a_build_over_its_limit_says_so_and_is_not_retried(self):
        error, _ = self.cargo(seconds=60, limit=1.5)
        self.assertIsInstance(error, build.RustBuildError)
        self.assertFalse(error.retryable)
        self.assertIn('Still compiling: libduckdb-sys', str(error))
        self.assertIn('MAGE_RUST_BUILD_TIMEOUT_SECONDS', str(error))

    def test_a_limit_leaves_time_for_duckdb_on_a_small_machine(self):
        self.assertGreaterEqual(build.BUILD_TIMEOUT_SECONDS, 7200)


class BuildProgressTest(TestCase):
    def test_colored_progress_and_lock_waits_are_shown_without_their_colors(self):
        """Cargo runs with CARGO_TERM_COLOR=always: a colored line never matched, so no
        build progress reached a log, nor a wait on another build's lock (I-567)."""
        self.assertEqual(
            progress_line('\x1b[1m\x1b[32m   Compiling\x1b[0m polars v0.55.2\n'),
            'Compiling polars v0.55.2',
        )
        self.assertEqual(
            progress_line('\x1b[1m\x1b[36m    Blocking\x1b[0m waiting for file lock on build '
                          'directory\n'),
            'Blocking waiting for file lock on build directory',
        )
        self.assertIsNone(progress_line('\x1b[1m\x1b[32m    Finished\x1b[0m dev profile\n'))
        self.assertIsNone(progress_line('warning: unused variable\n'))
