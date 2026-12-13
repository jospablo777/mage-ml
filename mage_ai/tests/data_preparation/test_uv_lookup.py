"""
uv is found where its installer puts it when it is not on PATH. A systemd service's PATH has
no ~/.local/bin: with PATH=/usr/bin:/bin, pipeline environments and Python workers failed with
"uv, which is not installed", with uv at ~/.local/bin/uv (Linux campaign, L-071).
"""
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.environments import base


@unittest.skipIf(os.name == 'nt', 'POSIX paths')
class UvLookupTest(unittest.TestCase):
    def home_with(self, relative: str) -> Path:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        uv = Path(folder.name, relative)
        uv.parent.mkdir(parents=True)
        uv.write_text('#!/bin/sh\n')
        uv.chmod(uv.stat().st_mode | stat.S_IXUSR)
        return Path(folder.name)

    def lookup(self, home: Path, **env) -> str:
        environ = {'PATH': '/nonexistent', 'HOME': str(home), **env}
        with patch.dict(os.environ, environ, clear=True), \
                patch.object(base.sys, 'executable', '/nonexistent/python'):
            return base._uv()

    def test_uv_in_the_installers_folder_is_found(self):
        home = self.home_with('.local/bin/uv')
        self.assertEqual(self.lookup(home), str(home / '.local' / 'bin' / 'uv'))

    def test_xdg_bin_home_and_the_old_cargo_folder(self):
        home = self.home_with('bin/uv')
        self.assertEqual(self.lookup(home, XDG_BIN_HOME=str(home / 'bin')),
                         str(home / 'bin' / 'uv'))
        home = self.home_with('.cargo/bin/uv')
        self.assertEqual(self.lookup(home), str(home / '.cargo' / 'bin' / 'uv'))

    def test_no_uv_anywhere_says_so(self):
        with tempfile.TemporaryDirectory() as home:
            with self.assertRaises(base.PipelineEnvironmentError):
                self.lookup(Path(home))
