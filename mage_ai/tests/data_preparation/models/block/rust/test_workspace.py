"""The Rust workspace of a project, without cargo: its setup by many threads at once (F-25)
and the generated crates of blocks that are gone (F-11)."""
import os
import tempfile
import time
import tomllib
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from mage_ai.data_preparation.models.block.rust import workspace as ws


class WorkspaceTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.repo = folder.name

    def crate(self, workspace, name, crates=None):
        return ws.write_block_crate(workspace, name, {'main.rs': 'fn main() {}\n'}, crates)

    def test_threads_that_start_together_set_up_a_new_project(self):
        for round_ in range(3):
            repo = os.path.join(self.repo, str(round_))
            os.makedirs(repo)
            barrier = Barrier(8)

            def start(index, repo=repo, barrier=barrier):
                barrier.wait()
                workspace = ws.init(repo)
                ws.sync_sdk(workspace)
                # Two threads per crate, as a block that two runs build.
                return self.crate(workspace, f'block_{index // 2}')

            with ThreadPoolExecutor(8) as pool:
                folders = list(pool.map(start, range(8)))
            workspace = ws.of_environment(repo)
            self.assertTrue((workspace.sdk / 'Cargo.toml').is_file())
            self.assertEqual((workspace.sdk / '.digest').read_text(), ws.sdk_digest())
            for folder in folders:
                tomllib.loads((folder / 'Cargo.toml').read_text())
            # No temporary folder is left.
            self.assertEqual(sorted(p.name for p in workspace.generated.iterdir()),
                             ['.lock', 'blocks', 'sdk'])
            self.assertEqual(len(list((workspace.generated / 'blocks').iterdir())), 4)

    def test_a_crate_that_names_a_removed_dependency_is_removed(self):
        workspace = ws.init(self.repo)
        text = workspace.cargo_toml.read_text()
        workspace.cargo_toml.write_text(
            text.replace('rayon = "1"', 'rayon = "1"\nzip = "4"'))
        old = self.crate(workspace, 'block_old')
        self.assertIn('zip', (old / 'Cargo.toml').read_text())
        self.assertEqual(ws.remove_stale_crates(workspace), [])
        workspace.cargo_toml.write_text(text)
        kept = self.crate(workspace, 'block_kept')
        self.assertEqual(ws.remove_stale_crates(workspace), ['block_old'])
        self.assertFalse(old.exists())
        self.assertTrue(kept.exists())

    def test_a_crate_nothing_built_for_a_month_is_removed(self):
        workspace = ws.init(self.repo)
        for name in ('block_gone', 'block_used'):
            folder = self.crate(workspace, name)
            month_ago = time.time() - 31 * 86400
            os.utime(folder, (month_ago, month_ago))
        # Asking for the crate again, unchanged, keeps it.
        self.crate(workspace, 'block_used')
        self.assertEqual(ws.remove_stale_crates(workspace), ['block_gone'])

    @unittest.skipIf(not hasattr(os, 'geteuid') or os.geteuid() == 0, 'root writes anywhere')
    def test_a_read_only_workspace_that_is_complete_is_used_as_it_is(self):
        workspace = ws.init(self.repo)
        (workspace.generated / '.lock').unlink()
        os.chmod(workspace.generated, 0o555)
        self.addCleanup(os.chmod, workspace.generated, 0o755)
        self.assertEqual(ws.init(self.repo).root, Path(self.repo) / 'rust')
