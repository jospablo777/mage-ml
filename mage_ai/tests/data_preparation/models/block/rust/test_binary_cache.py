"""
A damaged entry of the block binary cache (not executable, not a program) made its block
fail with "Permission denied" on every run until the file was removed by hand (I-1115).
"""
import os
import shutil
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from mage_ai.data_preparation.models.block.rust import build

GARBAGE = bytes.fromhex('eb1096d48421548111ed6e03f9ecde8087') * 200


class BinaryCacheTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def entry(self, content: bytes, executable: bool) -> Path:
        path = self.root / 'key' / 'block_crate'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        if executable:
            path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def test_a_program_is_used_and_damaged_entries_are_removed(self):
        program = self.root / 'program'
        # The contents only: macOS refuses to copy a system program's flags.
        shutil.copyfile(shutil.which('true'), program)
        program.chmod(0o755)
        self.assertTrue(build._cached_program(program))
        for executable in (False, True):
            with self.subTest(executable=executable):
                damaged = self.entry(GARBAGE, executable)
                self.assertFalse(build._cached_program(damaged))
                self.assertFalse(damaged.exists())
        self.assertFalse(build._cached_program(self.root / 'missing'))

    def test_a_damaged_entry_is_built_again(self):
        damaged = self.entry(GARBAGE, executable=False)
        prepared = MagicMock(key='key', crate='block_crate')

        class Built(Exception):
            pass

        with patch.object(build, 'binary_cache_dir', return_value=self.root), \
                patch.object(build.ws, 'remove_stale_crates'), \
                patch.object(build, '_run_cargo', side_effect=Built) as cargo:
            with self.assertRaises(Built):
                build.build(prepared, stream=False)
        cargo.assert_called_once()
        self.assertFalse(damaged.exists())
        self.assertTrue(os.path.isdir(self.root / 'key'))
