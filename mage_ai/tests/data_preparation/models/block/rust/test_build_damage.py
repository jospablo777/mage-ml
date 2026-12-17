import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block.rust import build


def failed(stderr: str) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(['cargo'], 101, '', stderr)


class DamagedBuildTest(unittest.TestCase):
    """A crash or power cut while cargo wrote a dependency left it truncated, and every later
    Rust block failed to link until the shared build folder was found and removed."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.target = Path(folder.name) / 'target'
        deps = self.target / 'release' / 'deps'
        deps.mkdir(parents=True)
        self.rlib = deps / 'libmongodb-8644fbd2db25fe20.rlib'
        # damaged_artifacts returns resolved paths (on macOS /var is /private/var, I-1084);
        # the messages keep the path as given.
        self.resolved = self.rlib.resolve()
        self.rlib.write_bytes(b'!<arch>\n')
        self.outside = Path(folder.name) / 'libelsewhere.rlib'
        self.outside.write_bytes(b'!<arch>\n')

    def lld(self, path):
        return (
            'error: linking with `cc` failed: exit status: 1\n'
            f'  = note: rust-lld: error: {path}: Archive::children failed: truncate\n'
            '          collect2: error: ld returned 1 exit status\n'
        )

    def test_the_messages_of_a_cut_file_name_it(self):
        messages = (
            self.lld(self.rlib),
            f'/usr/bin/ld: {self.rlib}: error adding symbols: file truncated\n',
            'error[E0786]: found invalid metadata files for crate `mongodb`\n'
            f"  = note: failed to mmap file '{self.rlib}'\n",
        )
        for message in messages:
            with self.subTest(message=message.splitlines()[0]):
                self.assertEqual(build.damaged_artifacts(message, self.target), [self.resolved])

    def test_only_files_in_the_build_folder_are_taken(self):
        self.assertEqual(build.damaged_artifacts(self.lld(self.outside), self.target), [])
        self.assertEqual(
            build.damaged_artifacts(f'error: could not find {self.rlib}\n', self.target), [],
        )

    def test_a_damaged_file_is_removed_and_the_build_runs_again(self):
        ok = subprocess.CompletedProcess(['cargo'], 0, '{}', '')
        with patch.object(build, '_run_cargo_once',
                          side_effect=[failed(self.lld(self.rlib)), ok]) as cargo, \
                patch.object(build.ws, 'target_dir', return_value=self.target):
            result = build._run_cargo(['build'], prepared=None, stream=False)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(cargo.call_count, 2)
        self.assertFalse(self.rlib.exists())
        self.assertTrue(self.outside.exists())

    def test_damage_that_stays_says_how_to_remove_the_folder(self):
        def still_damaged(*args, **kwargs):
            self.rlib.write_bytes(b'!<arch>\n')
            return failed(self.lld(self.rlib))

        with patch.object(build, '_run_cargo_once', side_effect=still_damaged) as cargo, \
                patch.object(build.ws, 'target_dir', return_value=self.target):
            result = build._run_cargo(['build'], prepared=None, stream=False)
        self.assertEqual(cargo.call_count, 2)
        self.assertIn('mage storage clean --area rust_builds --all', result.stderr)

    def test_an_ordinary_failure_runs_once(self):
        with patch.object(build, '_run_cargo_once',
                          return_value=failed('error[E0308]: mismatched types\n')) as cargo, \
                patch.object(build.ws, 'target_dir', return_value=self.target):
            build._run_cargo(['build'], prepared=None, stream=False)
        self.assertEqual(cargo.call_count, 1)
