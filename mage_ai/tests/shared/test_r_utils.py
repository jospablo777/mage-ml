import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.tests.shared import r_utils


class RequiresRTest(unittest.TestCase):
    def outcome(self, missing_output: str):
        """Runs a test guarded by requires_r('arrow'); Rscript reports missing_output."""
        with tempfile.TemporaryDirectory() as folder:
            rscript = Path(folder) / 'Rscript'
            rscript.write_text(f'#!/bin/sh\nprintf "{missing_output}"\n')
            rscript.chmod(0o755)
            with patch.dict(os.environ, {'PATH': f'{folder}{os.pathsep}{os.environ["PATH"]}'}):
                r_utils.missing_r_packages.cache_clear()
                self.addCleanup(r_utils.missing_r_packages.cache_clear)

                class Guarded(unittest.TestCase):
                    @r_utils.requires_r('arrow')
                    def test_it(self):
                        pass

                return unittest.TextTestRunner(stream=open(os.devnull, 'w')).run(
                    Guarded('test_it'),
                )

    def test_a_missing_package_skips_the_test_and_names_it(self):
        result = self.outcome('arrow\\n')
        self.assertEqual(len(result.skipped), 1)
        self.assertIn('arrow', result.skipped[0][1])

    def test_with_every_package_the_test_runs(self):
        result = self.outcome('')
        self.assertEqual(result.skipped, [])
        self.assertTrue(result.wasSuccessful())
