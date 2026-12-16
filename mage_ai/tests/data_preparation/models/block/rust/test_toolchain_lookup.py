"""
Rust blocks find rustc where cargo really is. With cargo on PATH as a link to rustup's proxy
(/usr/bin/cargo -> ~/.cargo/bin/cargo, as on the campaign's machine), a block failed with
"No such file or directory: '/usr/bin/rustc'", while `mage rust status` said Rust blocks
could build (Linux campaign, L-070).
"""
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.models.block.rust import build, project


def tool(path: Path, name: str) -> None:
    path.write_text(f'#!/bin/sh\necho "{name} 1.98.0 (test)"\n')
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


@unittest.skipIf(os.name == 'nt', 'symbolic links and shell scripts')
class ToolchainLookupTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.real = root / 'home' / '.cargo' / 'bin'
        self.real.mkdir(parents=True)
        tool(self.real / 'cargo', 'cargo')
        tool(self.real / 'rustc', 'rustc')
        self.path_bin = root / 'usr' / 'bin'
        self.path_bin.mkdir(parents=True)
        (self.path_bin / 'cargo').symlink_to(self.real / 'cargo')
        env = {'PATH': str(self.path_bin), 'CARGO_HOME': str(root / 'nowhere')}
        patcher = patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)
        build._rustc_version.cache_clear()
        self.addCleanup(build._rustc_version.cache_clear)

    def test_rustc_is_found_beside_the_linked_cargo(self):
        self.assertEqual(build._cargo(), str(self.path_bin / 'cargo'))
        # The temporary folder is a link on macOS (/var is /private/var); compare files.
        self.assertEqual(Path(build._rustc()).resolve(), (self.real / 'rustc').resolve())
        self.assertIn('rustc 1.98.0', build._rustc_version(str(self.real)))

    def test_status_reports_the_tools_the_build_uses(self):
        with tempfile.TemporaryDirectory() as repo:
            found = project.status(repo)
        self.assertIn('cargo 1.98.0', found['details']['cargo'])
        self.assertIn('rustc 1.98.0', found['details']['rustc'])
        self.assertEqual(found['problems'], [])
